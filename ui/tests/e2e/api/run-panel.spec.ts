import type { Locator, Page } from '@playwright/test'
import { ago, errorGroup, execution, history, purgedRun, stats, type FakeApi } from '../../fake/api'
import { expect, open, stopClocks, test, titled } from '../fixtures'
import { painted } from '../bars'

type Run = ReturnType<typeof execution>
type Stats = ReturnType<typeof stats>

const RUN = 'e-run-0001'
const panel = (page: Page, name = 'orders_sync') => page.getByRole('dialog', { name, exact: true })
/** The tab on the screen: the one it takes the place of fades out, inert. */
const shown = (page: Page) => panel(page).locator('[role=tabpanel]:not([inert])')
const jobs = (page: Page) => panel(page).getByRole('region', { name: 'Jobs', exact: true })
const fact = (page: Page, name: string) => panel(page).locator('dl > div').filter({ has: page.getByRole('term').filter({ hasText: new RegExp(`^${name}$`) }) })
const about = (page: Page) => panel(page).getByRole('region', { name: 'Started with' })
const byState = (page: Page) => panel(page).getByRole('list', { name: 'Jobs by state' })
/** Why it ended, or waits. It is no live region, so it has no role. */
const alert = (page: Page) => panel(page).locator('[data-slot=alert]')
const STATS = /^\/executions\/[^/]+\/stats$/

/** The seeded running run, changed, and its stats. */
function run(api: FakeApi, over: Partial<Run> = {}, more: Partial<Stats> = {}) {
  const e = api.db.executions[0]
  Object.assign(e, over)
  api.db.stats.set(e.execution_id, stats(e, more))
  return e
}
const EMPTY = { total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, records_in: 0, records_out: 0, records_skipped: 0 }
/** The stream that also sends the stats of `id`. */
async function streamOf(api: FakeApi, id: string) {
  await expect.poll(() => api.streams!.some((s) => s.open && s.execution === id)).toBe(true)
  return api.streams!.find((s) => s.open && s.execution === id)!
}

/** Holds the bars where they start to move, to be moved by hand: how many frames the browser draws is no matter. */
async function holdBars(page: Page) {
  await page.evaluate(() => {
    const w = window as unknown as { moving: Animation[] }
    w.moving = []
    const hold = () => {
      for (const a of document.getAnimations()) {
        if (w.moving.includes(a) || !((a.effect as KeyframeEffect).target as Element).matches('.flow > span, .capacity-fill')) continue
        a.pause()
        a.currentTime = 0
        w.moving.push(a)
      }
      requestAnimationFrame(hold)
    }
    hold()
  })
}

test.describe('a run that is', () => {
  test('waiting to be planned', async ({ page, api, server }) => {
    run(api, { ...EMPTY, state: 'pending', plan_complete: false }, { checkpoints: [] })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(panel(page).locator('[data-state=pending]')).toHaveText('Pending')
    await expect(jobs(page)).toContainText('planning…')
    await expect(jobs(page).getByRole('img', { name: 'Planning jobs…' })).toBeVisible()
    await expect(fact(page, 'Running for')).toContainText('—')
    await expect(panel(page).getByRole('button', { name: 'Pause' })).toBeVisible()
    await expect(panel(page).getByRole('note')).toBeHidden()
  })

  test('being planned counts the jobs saved so far', async ({ page, api, server }) => {
    run(api, { ...EMPTY, plan_complete: false }, { jobs_pending: 3, jobs_running: 0 })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(jobs(page)).toContainText('of 3 finished · planning…')
    await expect(byState(page).getByRole('button')).toHaveText(['Pending 3'])
    await expect(panel(page).getByRole('tab', { name: 'Jobs 3' })).toBeVisible()
    // The list, whose row counts no job yet, says the same.
    await panel(page).getByRole('button', { name: 'Close' }).click()
    await expect(page.getByRole('table')).toContainText('3 jobs so far')
  })

  test('running: its jobs by state, what is in flight, its checkpoints and its totals', async ({ page, api, server }) => {
    run(
      api,
      { total_jobs: 1200, jobs_dispatched: 700, jobs_completed: 430, jobs_failed: 0, deduplicated_jobs: 20, records_in: 43_210, records_out: 40_000, records_skipped: 1, records_deduplicated: 2, started_at: ago(4) },
      { jobs_pending: 500, jobs_running: 100, jobs_completed: 410, jobs_retry_scheduled: 1, max_in_flight: 1000 },
    )
    await open(page, `/executions?run=${RUN}`, server)
    await expect(panel(page).locator('[data-state=running]')).toHaveText('Running')
    await expect(byState(page).getByRole('button')).toHaveText(['Completed 410', 'Deduplicated 20', 'Running 100', 'Dispatched 170', 'Pending 500'])
    await expect(jobs(page).getByRole('img', { name: '410 completed, 20 deduplicated, 100 running, 170 dispatched, 500 pending' })).toBeVisible()
    await expect(jobs(page)).toContainText('of 1,200 finished · plan complete')
    await expect(jobs(page).getByLabel('430', { exact: true })).toBeVisible()
    await expect(jobs(page).getByRole('meter', { name: 'Jobs in flight' })).toHaveAttribute('aria-valuenow', '270')
    await expect(jobs(page)).toContainText('270 / 1,000 in flight')
    await expect(jobs(page).getByRole('img', { name: '1 of 2 checkpoints done' })).toBeVisible()
    await expect(jobs(page)).toContainText('Checkpoints1 of 2')
    await expect(jobs(page)).toContainText('1 record skipped by its steps · 2 records already sent before')
    await expect(jobs(page)).toContainText('1 retry scheduled by job_retry')
    await expect(fact(page, 'Started')).toContainText('4 min ago')
    await expect(fact(page, 'Running for')).toContainText(/4m \d\ds/)
    await expect(fact(page, 'Running for')).toContainText('done at about')
    await expect(fact(page, 'Records in')).toContainText('43.2k')
    await expect(fact(page, 'Records in')).toContainText('from SqlSource')
    await expect(fact(page, 'Records out')).toContainText('to KafkaDestination')
    await expect(about(page)).toContainText('region=eu')
    // A state's count leads to its jobs.
    await byState(page).getByRole('button', { name: /Dispatched/ }).click()
    await expect(page).toHaveURL(/view=jobs&jstate=dispatched$/)
  })

  test('running with many checkpoints draws the first thirty', async ({ page, api, server }) => {
    const done = stats(execution()).checkpoints[0]
    run(api, {}, { checkpoints: Array.from({ length: 45 }, (_, i) => ({ ...done, batch_number: i, state: i < 3 ? 'completed' : 'pending' })) })
    await open(page, `/executions?run=${RUN}`, server)
    const squares = jobs(page).getByRole('img', { name: '3 of 45 checkpoints done' }).locator('i')
    await expect(squares).toHaveCount(30)
    await expect(jobs(page).locator('.checkpoints .done')).toHaveCount(3)
    await expect(jobs(page).locator('.checkpoints .now')).toHaveCount(1)
  })

  for (const [name, over, said] of [
    ['one job', { jobs_waited: 1, wait_seconds: 0.5 }, '1 job waited for the record rate limit, 500 ms in all'],
    ['jobs parked between their slices', { jobs_waited: 7, wait_seconds: 75, jobs_parked: 3, parks: 12 }, '7 jobs waited for the record rate limit, 1m 15s in all'],
  ] as const) {
    test(`held back by its record rate limit: ${name}`, async ({ page, api, server }) => {
      run(api, { record_rate_limit: 30 }, { record_rate: { jobs_limited: 9, jobs_stopped: 0, records: 90, jobs_parked: 0, parks: 0, ...over } })
      await open(page, `/executions?run=${RUN}`, server)
      await expect(jobs(page)).toContainText(said)
      await panel(page).getByRole('tab', { name: 'Configuration' }).click()
      await expect(panel(page).getByRole('region', { name: 'Plan and limits' })).toContainText('Record rate limit30 records / min')
    })
  }

  for (const [pending, said] of [
    [6, '6 jobs wait as pending.'],
    [1, '1 job waits as pending.'],
  ] as const) {
    test(`paused with ${pending} left`, async ({ page, api, server }) => {
      run(api, { state: 'paused' }, { jobs_pending: pending, jobs_running: 0 })
      await open(page, `/executions?run=${RUN}`, server)
      await expect(alert(page).filter({ hasText: 'Paused.' })).toContainText(`${said} Resume starts a new dispatch loop; nothing is lost.`)
      await expect(panel(page).getByRole('button', { name: 'Resume' })).toBeVisible()
      await expect(panel(page).getByRole('button', { name: 'Pause' })).toBeHidden()
    })
  }

  test('paused with nothing to process only ends when it is resumed', async ({ page, api, server }) => {
    run(api, { ...EMPTY, state: 'paused' })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(panel(page).getByRole('note')).toContainText('This run has no jobs. The source had nothing to process for these parameters, so nothing was sent. Resume ends the run.')
    await expect(panel(page).getByText(/wait as pending/)).toBeHidden()
    await expect(panel(page).getByRole('button', { name: 'Change parameters and run again' })).toBeHidden()
  })

  test('completed', async ({ page, api, server }) => {
    run(api, { state: 'completed', jobs_dispatched: 10, jobs_completed: 10, started_at: ago(4), completed_at: ago(1), records_skipped: 0, records_in: 1 }, { checkpoints: [] })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(panel(page).locator('[data-state=completed]')).toHaveText('Completed')
    await expect(byState(page).getByRole('button')).toHaveText(['Completed 10'])
    await expect(fact(page, 'Took')).toContainText('3m 00s')
    // What only an open run has.
    await expect(jobs(page).getByRole('meter')).toBeHidden()
    await expect(jobs(page)).not.toContainText(/Checkpoints|skipped|waited|retry/)
    await expect(panel(page).getByRole('button', { name: 'Run again' })).toBeVisible()
    await expect(panel(page).getByRole('button', { name: /^(Cancel|Pause)$/ })).toHaveCount(0)
    await expect(panel(page).getByRole('region', { name: 'Errors' })).toBeHidden()
  })

  test('completed without data offers other parameters', async ({ page, api, server }) => {
    run(api, { ...EMPTY, state: 'completed', no_data: true, completed_at: ago(1) })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(panel(page).getByRole('note')).toContainText('If you expected data, check the parameters and the source.')
    await expect(jobs(page)).toContainText('none created · plan complete')
    await expect(panel(page).getByText('No jobs', { exact: true })).toBeVisible()
    await panel(page).getByRole('button', { name: 'Change parameters and run again' }).click()
    await expect(page.getByRole('dialog', { name: 'Run orders_sync' }).getByRole('combobox', { name: /^region/ })).toContainText('eu')
  })

  test('failed says why, and its errors by type', async ({ page, api, server }) => {
    const { execution_id: id } = Object.assign(api.db.executions[1], { jobs_failed: 1234, total_jobs: 1236, deduplicated_jobs: 0 })
    api.db.errors.set(id, ['DestinationError', 'KeyError', 'TimeoutError', 'ValueError'].map((error_type, i) => errorGroup({ error_type, count: i === 1 ? 1 : 411, sample_error_message: `${error_type}: message ${i}` })))
    await open(page, `/executions?run=${id}`, server)
    await expect(alert(page)).toContainText('Failed2 of 4 jobs failed; see /executions/e-done-0002/errors')
    const errors = panel(page).getByRole('region', { name: 'Errors' })
    await expect(errors).toContainText('1,234 failed jobs')
    // The first three; the rest is a tab away.
    await expect(errors.getByRole('listitem')).toHaveCount(3)
    await expect(errors.getByRole('listitem').nth(1)).toContainText('KeyError1 job message 1')
    await expect(fact(page, 'Took')).toContainText('10m 00s')
    await expect(fact(page, 'Took')).toContainText('local')
    await errors.getByRole('button', { name: /^KeyError/ }).click()
    await expect(page).toHaveURL(/view=jobs&jstate=failed&jerr=KeyError$/)
    await expect(shown(page).getByRole('table')).toBeVisible()
    await panel(page).getByRole('tab', { name: 'Overview' }).click()
    await errors.getByRole('button', { name: 'All errors' }).click()
    await expect(page).toHaveURL(/view=errors$/)
    await expect(shown(page).getByRole('heading', { level: 3 })).toHaveText(['DestinationError', 'KeyError', 'TimeoutError', 'ValueError'])
  })

  for (const [hours, says] of [
    // 10 of 40 jobs in that time, so three times as long again.
    [1, /done at about 15:00$/],
    [6, /done at about Tomorrow 06:00$/],
    [20, /done at about 20 Dec 00:00, in 3 d$/],
  ] as const) {
    test(`after ${hours} h, says when it should end, with the day when that is not today`, async ({ page, api, server }) => {
      await stopClocks(page, api, Date.parse('2026-12-17T12:00:00Z'))
      const begun = new Date(Date.parse('2026-12-17T12:00:00Z') - hours * 3_600_000).toISOString().replace('Z', '')
      const pace = Array<number>(30).fill(10 / (hours * 60))
      run(api, { state: 'running', created_at: begun, started_at: begun, total_jobs: 40, jobs_dispatched: 20, jobs_completed: 10, jobs_failed: 0, deduplicated_jobs: 0 }, { jobs_per_minute: pace })
      await open(page, `/executions?run=${RUN}`, server)
      await expect(fact(page, 'Running for')).toContainText(says)
    })
  }

  test('failed while it was planned can only be started again', async ({ page, api, server }) => {
    run(api, { ...EMPTY, state: 'failed', plan_complete: false, completed_at: ago(1), error_message: 'The manager stopped while planning this execution; run it again' }, { jobs_cancelled: 3 })
    await open(page, `/executions?run=${RUN}`, server)
    const failed = alert(page)
    await expect(failed).toContainText('The source position is not saved, so a plan cannot be continued.')
    await expect(jobs(page)).toContainText('of 3 finished · plan incomplete')
    await expect(byState(page).getByRole('button')).toHaveText(['Cancelled 3'])
    await failed.getByRole('button', { name: 'Run again with the same params' }).click()
    await expect(page.getByRole('dialog', { name: 'Run orders_sync' })).toContainText('Filled in from execution e-run-00')
  })

  test('cancelled', async ({ page, api, server }) => {
    run(api, { state: 'cancelled', completed_at: ago(1), error_message: 'Cancelled by operator' })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(alert(page)).toContainText('CancelledCancelled by operator')
    await expect(alert(page)).not.toContainText('Failed')
    await expect(byState(page).getByRole('button')).toHaveText(['Completed 4', 'Cancelled 6'])
  })
})

test.describe('what it was started with', () => {
  test('the trigger, the parent, the reason and every parameter, a long one whole when asked', async ({ page, api, server }) => {
    const long = `SELECT ${'a_column, '.repeat(12)}last`
    run(api, { triggered_by: 'pipeline_start', parent_execution_id: 'e-old-0003', depth: 1, reason: 'Two lines\nof reason' }, { runtime_params: { region: 'eu', limit: 5, sql: long } })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(panel(page).getByText('depth 1')).toBeVisible()
    await expect(about(page)).toContainText('Started by a job of enrich_users · e-old-00')
    await expect(about(page)).toContainText('Two lines')
    await expect(about(page)).toContainText('limit=5')
    await about(page).getByTitle('Show the whole value').click()
    await expect(page.getByText(long, { exact: true })).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(page.getByText(long, { exact: true })).toBeHidden()
    await expect(panel(page)).toBeVisible()
    // The parent opens in the same panel, and Back returns.
    await about(page).getByRole('link', { name: /enrich_users/ }).click()
    await expect(panel(page, 'enrich_users')).toBeVisible()
    expect(page.url()).toMatch(/run=e-old-0003$/)
    await page.goBack()
    await expect(panel(page)).toBeVisible()
    await about(page).getByRole('link', { name: 'orders_sync', exact: true }).click()
    await titled(page, 'orders_sync')
    await expect(page).toHaveURL(/#\/pipelines\/orders_sync$/)
  })

  test('a parent that is gone is known by its ID, and no parameters are said to be none', async ({ page, api, server }) => {
    run(api, { triggered_by: 'run_pipeline', parent_execution_id: 'gone-0000-1', depth: 1 }, { runtime_params: {} })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(about(page)).toContainText('Chained by a hook of gone-000')
    await expect(about(page)).toContainText('no params')
    await expect(about(page)).not.toContainText('Reason')
  })

  test('a run of a pipeline that is not registered any more cannot be started again', async ({ page, api, server }) => {
    api.db.pipelines = api.db.pipelines.filter((p) => p.name !== 'orders_sync')
    run(api, { ...EMPTY, state: 'completed', completed_at: ago(1), mode: null, records_in: null, records_out: null })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(fact(page, 'Records in')).toContainText('—from the source')
    await expect(fact(page, 'Records out')).toContainText('—to the destination')
    await expect(panel(page).getByRole('note')).toBeVisible()
    await expect(panel(page).getByRole('button', { name: /[Rr]un again/ })).toHaveCount(0)
  })

  test('a run never began in the future, whatever the clocks say', async ({ page, api, server }) => {
    run(api, { started_at: ago(-2) })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(fact(page, 'Running for')).toContainText('0 ms')
  })
})

test.describe('what only its stats say', () => {
  test('is not made up until they have been read', async ({ page, server }) => {
    const release = server.hold('GET', STATS)
    await open(page, `/executions?run=${RUN}`, server)
    await expect(about(page)).toContainText('ParametersReading…')
    await expect(byState(page).getByRole('button')).toHaveText(['Completed 4'])
    await expect(jobs(page).getByRole('meter')).toBeHidden()
    await panel(page).getByRole('tab', { name: 'Child runs' }).click()
    await expect(shown(page).getByLabel('Loading')).toBeVisible()
    await panel(page).getByRole('tab', { name: 'Configuration' }).click()
    await expect(shown(page)).toContainText('In-flight windowReading…')
    await expect(shown(page)).toContainText('CheckpointsReading…')
    release()
    await expect(shown(page)).toContainText('In-flight window1,000 jobs')
    await expect(shown(page)).toContainText('"region": "eu"')
    await panel(page).getByRole('tab', { name: 'Child runs' }).click()
    await expect(shown(page)).toContainText('No child pipelines')
  })

  test('is said to be unread while the manager is away, and is read once it is back', async ({ page, api, server }) => {
    Object.assign(api.db.executions[0], { state: 'paused', plan_complete: false, total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0 })
    api.db.executions.push(execution({ execution_id: 'e-half-0004', state: 'paused', created_at: ago(100) }))
    const mend = api.fail('GET', STATS, 502, { error: 'The manager is unavailable' })
    await open(page, '/executions?run=e-half-0004', server)
    await expect(about(page)).toContainText('ParametersCould not be read')
    await expect(panel(page).getByText('Unfinished jobs wait as pending.')).toBeVisible()
    for (const tab of ['Child runs', 'Configuration']) {
      await panel(page).getByRole('tab', { name: tab }).click()
      await expect(shown(page)).toContainText(/could not be read/i)
    }
    // A run whose row counts no job yet: whether it has any is not known.
    await open(page, `/executions?run=${RUN}&view=jobs`, server)
    await expect(shown(page)).toContainText('This could not be read')
    mend()
    await expect(shown(page)).toContainText('No jobs planned yet')
  })

  test('a run the list does not hold is read on its own', async ({ page, api, server }) => {
    for (let i = 0; i < 200; i++) api.db.executions.push(execution({ execution_id: `e-x-${i}`, created_at: ago(2) }))
    Object.assign(api.db.executions[2], { created_at: ago(600), completed_at: ago(599) })
    const mend = api.fail('GET', STATS, 502, { error: 'The manager is unavailable' })
    await open(page, '/executions?run=e-old-0003', server)
    const unknown = panel(page, 'Execution')
    await expect(unknown).toContainText('This could not be read')
    await expect(unknown).toContainText('The console keeps asking.')
    mend()
    await expect(panel(page, 'enrich_users')).toBeVisible()
    await expect(panel(page, 'enrich_users').locator('[data-state=completed]')).toBeVisible()
  })
})

test.describe('a run that is not there', () => {
  test('may be of another environment', async ({ page, server }) => {
    const release = server.hold('GET', STATS)
    await open(page, '/executions?state=failed&run=nope-0000-1', server)
    await expect(panel(page, 'Execution').getByLabel('Loading')).toBeVisible()
    release()
    await expect(panel(page, 'Execution').getByRole('heading', { name: 'No execution nope-000' })).toBeVisible()
    await expect(panel(page, 'Execution')).toContainText('It may have been deleted: a finished run is kept for a limited time only.')
    await panel(page, 'Execution').getByRole('button', { name: 'Close' }).click()
    await expect(page).toHaveURL(/#\/executions\?state=failed$/)
  })

  test('is looked for in the history too', async ({ page, api, server }) => {
    api.db.history = history()
    const release = server.hold('GET', /^\/analytics\/executions\/nope-0000-1$/)
    await open(page, '/executions?run=nope-0000-1', server)
    await expect.poll(() => api.sent('GET', /^\/analytics\/executions\/nope-0000-1$/).length).toBe(1)
    await expect(panel(page, 'Execution').getByLabel('Loading')).toBeVisible()
    release()
    await expect(panel(page, 'Execution')).toContainText('Neither Postgres nor the history holds it.')
  })
})

test.describe('live', () => {
  const pushed = (e: Run, over: Partial<Stats>) => stats({ ...e }, over)

  test('the run changes as it is pushed, and is not polled meanwhile', async ({ page, api, server }) => {
    await page.clock.install()
    const e = run(api)
    await open(page, `/executions?run=${RUN}`, server)
    await expect(jobs(page)).toContainText('of 10 finished')
    const stream = await streamOf(api, RUN)
    stream.send('execution', pushed(e, { jobs_completed: 7, jobs_dispatched: 9, jobs_pending: 1, records_out: 777 }))
    await expect(byState(page).getByRole('button')).toHaveText(['Completed 7', 'Running 2', 'Pending 1'])
    await expect(fact(page, 'Records out')).toContainText('777')
    const read = api.sent('GET', STATS).length
    await page.clock.runFor(10_000)
    expect(api.sent('GET', STATS)).toHaveLength(read)

    stream.send('execution', pushed({ ...e, state: 'completed', jobs_completed: 10, completed_at: ago(0) }, {}))
    await expect(panel(page).locator('[data-state=completed]')).toHaveText('Completed')
    await expect(panel(page).getByRole('button', { name: 'Run again' })).toBeVisible()
  })

  test('its bars move without laying out the page at each frame', async ({ page, api, server }) => {
    const e = run(api, {}, { max_in_flight: 10 })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(jobs(page)).toContainText('of 10 finished')
    const stream = await streamOf(api, RUN)
    await holdBars(page)
    stream.send('execution', pushed(e, { jobs_completed: 7, jobs_running: 1, jobs_pending: 2, max_in_flight: 10 }))
    const moving = () => page.evaluate(() => (window as unknown as { moving: Animation[] }).moving.map((a) => ((a.effect as KeyframeEffect).target as Element).className))
    await expect.poll(moving).toEqual(expect.arrayContaining(['seg-completed', 'capacity-fill']))

    const browser = await page.context().newCDPSession(page)
    await browser.send('Performance.enable')
    const layouts = async () => (await browser.send('Performance.getMetrics')).metrics.find((m) => m.name === 'LayoutCount')!.value
    const before = await layouts()
    await page.evaluate(async () => {
      for (let ms = 10; ms <= 400; ms += 10) {
        // One that was cancelled would start again.
        for (const a of (window as unknown as { moving: Animation[] }).moving) if (a.playState !== 'idle') a.currentTime = ms
        await new Promise(requestAnimationFrame)
      }
    })
    // 40 frames; what else the page does meanwhile (its clock) lays it out once or twice.
    expect((await layouts()) - before).toBeLessThan(10)
  })

  test('its bars move from where they were, however little is left', async ({ page, api, server }) => {
    const e = run(api, { total_jobs: 1000, jobs_dispatched: 1000, jobs_completed: 300 }, { jobs_running: 700, jobs_pending: 0 })
    await open(page, `/executions?run=${RUN}`, server)
    const track = jobs(page).locator('.capacity-track')
    const flow = jobs(page).locator('.flow')
    const of = async (bar: Locator, part: string) => (await painted(bar)).filter((p) => p === part).length
    await expect(jobs(page)).toContainText('700 / 1,000 in flight')
    const before = { inFlight: await of(track, 'capacity-fill'), running: await of(flow, 'seg-running') }
    const stream = await streamOf(api, RUN)
    await holdBars(page)
    for (const left of [1, 0]) {
      stream.send('execution', pushed(e, { jobs_completed: 1000 - left, jobs_running: left, jobs_pending: 0 }))
      await expect(jobs(page)).toContainText(`${left} / 1,000 in flight`)
      expect(Math.abs((await of(track, 'capacity-fill')) - before.inFlight), `${left} in flight`).toBeLessThanOrEqual(1)
      // The last one ran: its part is gone, as the state is.
      if (left) expect(Math.abs((await of(flow, 'seg-running')) - before.running)).toBeLessThanOrEqual(1)
    }
  })

  test('an answer asked for before an event does not undo it', async ({ page, api, server }) => {
    const e = run(api, { records_out: 390 })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(fact(page, 'Records out')).toContainText('390')
    const stream = await streamOf(api, RUN)
    const release = server.hold('GET', STATS)
    const asked = api.sent('GET', STATS).length
    // Polled until the first event: the next reading is on its way, with 390.
    await expect.poll(() => api.sent('GET', STATS).length).toBeGreaterThan(asked)
    stream.send('execution', pushed(e, { records_out: 512 }))
    await expect(fact(page, 'Records out')).toContainText('512')
    const stale = page.waitForResponse((r) => STATS.test(new URL(r.url()).pathname))
    release()
    await (await stale).finished()
    stream.send('execution', pushed(e, { records_out: 512, records_skipped: 77 }))
    await expect(jobs(page)).toContainText('77 records skipped')
    await expect(fact(page, 'Records out')).toContainText('512')
  })

  test('when the stream breaks off the run is polled, and followed again', async ({ page, api, server }) => {
    const e = run(api)
    await open(page, `/executions?run=${RUN}`, server)
    const stream = await streamOf(api, RUN)
    stream.send('execution', pushed(e, { jobs_retry_scheduled: 2 }))
    await expect(jobs(page)).toContainText('2 retries scheduled by job_retry')
    api.db.stats.set(RUN, pushed(e, { jobs_retry_scheduled: 5 }))
    stream.end()
    await expect(jobs(page)).toContainText('5 retries scheduled by job_retry')
    await expect.poll(() => api.streams!.filter((s) => s.execution === RUN).length).toBeGreaterThan(1)
  })

  test('leaving the run stops asking for its stats', async ({ page, api, server }) => {
    await open(page, `/executions?run=${RUN}`, server)
    await streamOf(api, RUN)
    await panel(page).getByRole('button', { name: 'Close' }).click()
    await expect.poll(() => api.streams!.filter((s) => s.open).map((s) => s.execution)).toEqual([null])
  })
})

test('the tabs are in the address, so a link opens the same one', async ({ page, api, server }) => {
  run(api, { jobs_failed: 0 })
  await open(page, `/executions?q=orders&run=${RUN}`, server)
  const tab = (name: string | RegExp) => panel(page).getByRole('tab', { name })
  await expect(tab('Overview')).toHaveAttribute('aria-selected', 'true')
  for (const [name, view] of [[/^Jobs/, 'jobs'], [/^Errors/, 'errors'], ['Child runs', 'lineage'], ['Timeline', 'hooks'], ['Configuration', 'params']] as const) {
    await tab(name).click()
    await expect(tab(name)).toHaveAttribute('aria-selected', 'true')
    await expect(page).toHaveURL(new RegExp(`\\?q=orders&run=${RUN}&view=${view}$`))
  }
  await page.reload()
  await expect(tab('Configuration')).toHaveAttribute('aria-selected', 'true')
  await tab('Configuration').press('Home')
  await page.keyboard.press('Enter')
  await expect(page).toHaveURL(new RegExp(`run=${RUN}$`))
  await panel(page).getByRole('button', { name: 'See jobs' }).click()
  await expect(tab(/^Jobs/)).toHaveAttribute('aria-selected', 'true')
  await panel(page).getByRole('button', { name: 'Close' }).click()
  await expect(page).toHaveURL(/#\/executions\?q=orders$/)
})

test('the errors in short say so while they are read, and when they cannot be', async ({ page, api, server }) => {
  const mend = api.fail('GET', /\/errors$/, 502)
  const release = server.hold('GET', /\/errors$/)
  await open(page, '/executions?run=e-done-0002', server)
  const errors = panel(page).getByRole('region', { name: 'Errors' })
  await expect(errors).toContainText('2 failed jobs')
  await expect(errors).toContainText('Reading…')
  release()
  await expect(errors).toContainText('Could not be read')
  mend()
})

test('a run of the history that had no jobs is marked so', async ({ page, api, server }) => {
  const past = purgedRun()
  Object.assign(past.detail.execution, { state: 'completed', total_jobs: 0, jobs_completed: 0, jobs_failed: 0, error_message: null })
  api.db.history = history({ runs: { 'e-hist-1': { ...past, jobs: [] } } })
  await open(page, '/executions?run=e-hist-1', server)
  await expect(panel(page)).toContainText('Completed')
  await expect(panel(page).getByText('No jobs', { exact: true })).toBeVisible()
})
