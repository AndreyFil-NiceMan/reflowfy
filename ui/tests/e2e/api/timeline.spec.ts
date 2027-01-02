import type { Page } from '@playwright/test'
import type { ExecutionRow } from '../../../src/api/schema'
import { execution, history, historyStatus, listedPipeline, stats, SCHEDULE, type FakeApi } from '../../fake/api'
import { expect, open, stopClocks, test } from '../fixtures'
import type { Served } from '../server'

// Noon of a day without a change of the clock, by the reader's own clock whatever its zone.
const NOW = new Date(2026, 11, 17, 12, 0).getTime()
const MIN = 60_000
const HOUR = 60 * MIN
/** `minutes` before now, as the manager writes a time. */
const at = (minutes: number) => new Date(NOW - minutes * MIN).toISOString().replace('Z', '')

/** A run that began and ended so many minutes ago; `ended` null: still open. */
const run = (execution_id: string, began: number, ended: number | null, over: Partial<ExecutionRow> = {}) =>
  execution({
    execution_id,
    state: ended === null ? 'running' : 'completed',
    created_at: at(began),
    started_at: at(began),
    completed_at: ended === null ? null : at(ended),
    total_jobs: 10,
    jobs_dispatched: 10,
    jobs_completed: 10,
    ...over,
  })

test.use({ seed: false })
test.beforeEach(({ page, api }) => stopClocks(page, api, NOW))

const timeline = (page: Page) => page.getByRole('region', { name: 'Timeline' })
const plot = (page: Page) => page.getByRole('group', { name: /^Run timeline/ })
const row = (page: Page, pipeline: string) => page.locator(`[data-pipeline="${pipeline}"]`)
const folder = (page: Page, name: string) => page.locator(`[data-folder="${name}"]`)
const bar = (page: Page, id: string) => page.locator(`[data-run="${id}"]`)
const legend = (page: Page, state: string) => page.getByRole('group', { name: 'Show runs by state' }).getByRole('button', { name: new RegExp(`^${state}`) })
const range = (page: Page) => page.locator('.range-button')
const filter = (page: Page) => page.getByRole('searchbox', { name: 'Filter pipelines' })
const tip = (page: Page) => page.locator('.rt-tip')

/** What the manager counts of `runs`, all their jobs in the range. */
const finished = (runs: ExecutionRow[]) =>
  [...new Set(runs.map((e) => e.pipeline_name))].map((pipeline) => {
    const sum = (of: (e: ExecutionRow) => number | null | undefined) => runs.filter((e) => e.pipeline_name === pipeline).reduce((n, e) => n + (of(e) ?? 0), 0)
    return { pipeline, completed: sum((e) => e.jobs_completed), failed: sum((e) => e.jobs_failed), deduplicated: 0, records_out: 0 }
  })

async function show(page: Page, api: FakeApi, server: Served, runs: ExecutionRow[], route = '/') {
  api.db.executions = runs
  api.db.timeline!.pipelines = finished(runs)
  await open(page, route, server)
  if (runs.length) await expect(page.locator('.rt-bar').first()).toBeVisible()
  // That note takes a line of its own: the rows move up when it goes.
  await expect(timeline(page)).not.toContainText('reading older runs')
}

/** Where a time is on the axis, in page pixels, in a view from `from` to `to`. */
async function axisOf(page: Page, from = NOW - 6 * HOUR, to = NOW + HOUR) {
  const box = (await page.locator('.rt-axis .rt-track').boundingBox())!
  return { ...box, left: box.x, x: (t: number) => box.x + ((t - from) / (to - from)) * box.width, right: box.x + box.width, under: box.y + box.height + 12 }
}

const boxOf = async (page: Page, id: string) => (await bar(page, id).boundingBox())!

test.describe('a run as a bar', () => {
  test('is as long as it took, named by its state, start, length and jobs', async ({ page, api, server }) => {
    await show(page, api, server, [
      run('a', 300, 270),
      run('b', 240, 180, { state: 'failed', jobs_completed: 0, jobs_failed: 10, pipeline_name: 'billing' }),
      run('c', 120, 60, { state: 'cancelled', jobs_completed: 2, pipeline_name: 'crm_sync' }),
      run('d', 30, null, { state: 'paused', jobs_completed: 4, pipeline_name: 'invoices' }),
      run('e', 10, null, { state: 'pending', total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, plan_complete: false, pipeline_name: 'planned' }),
    ])
    for (const [id, name] of [
      ['a', 'orders_sync: Completed, started 07:00, 30m 00s, 10 jobs'],
      ['b', 'billing: Failed, started 08:00, 1h 00m, 10 jobs, 10 failed'],
      ['c', 'crm_sync: Cancelled, started 10:00, 1h 00m, 10 jobs'],
      ['d', 'invoices: Paused, started 11:30, 30m 00s, 10 jobs'],
      ['e', 'planned: Planning, started 11:50, 10m 00s, Planning jobs…'],
    ])
      await expect(bar(page, id)).toHaveAccessibleName(name)

    const axis = await axisOf(page)
    const b = await boxOf(page, 'b')
    expect(Math.abs(b.x - axis.x(NOW - 4 * HOUR))).toBeLessThan(2)
    expect(Math.abs(b.x + b.width - axis.x(NOW - 3 * HOUR))).toBeLessThan(2)
    for (const [state, n] of [['Completed', 1], ['Running', 1], ['Failed', 1], ['Paused', 1], ['Cancelled', 1], ['Scheduled', 0]] as const) await expect(legend(page, state)).toHaveText(`${state} ${n}`)
    await expect(timeline(page)).toContainText('5 runs · 7 hours in view')
  })

  test('that was retried long after it ended is two bars, with nothing between them', async ({ page, api, server }) => {
    const idle_periods = [{ ended_at: at(290), reopened_at: at(20) }]
    await show(page, api, server, [run('retried', 300, 15, { idle_periods }), run('between', 200, 100)])
    const parts = bar(page, 'retried')
    await expect(parts).toHaveCount(2)
    for (const part of await parts.all()) await expect(part).toHaveAccessibleName('orders_sync: Completed, started 07:00, 15m 00s, 10 jobs')
    const axis = await axisOf(page)
    const [first, second] = [(await parts.nth(0).boundingBox())!, (await parts.nth(1).boundingBox())!]
    expect(Math.abs(first.x - axis.x(NOW - 300 * MIN))).toBeLessThan(2)
    expect(first.x + first.width).toBeLessThan(axis.x(NOW - 280 * MIN))
    expect(Math.abs(second.x - axis.x(NOW - 20 * MIN))).toBeLessThan(3)
    // The run between them needs no lane of its own.
    expect((await boxOf(page, 'between')).y).toBe(first.y)
    await expect(timeline(page)).toContainText('2 runs')
    await parts.nth(1).hover()
    await expect(tip(page)).toContainText('Took15m 00s')
    await expect(tip(page)).toContainText('Retried11:40')
  })

  test('that was retried says what each bar ran, and so does its panel', async ({ page, api, server }) => {
    const entry = (ended: number, reopened: number, total_jobs: number, jobs_completed: number, jobs_failed: number, jobs_requeued: number, over = {}) => ({ ended_at: at(ended), reopened_at: at(reopened), state: 'failed', total_jobs, jobs_completed, jobs_failed, jobs_running: 0, jobs_requeued, records_requeued: 0, error_type: null, ...over })
    const retried = run('again', 300, 5, {
      total_jobs: 202,
      jobs_completed: 202,
      idle_periods: [
        entry(280, 200, 200, 188, 12, 12),
        entry(180, 100, 200, 197, 3, 2),
        entry(90, 60, 200, 199, 1, 1, { error_type: 'KeyError' }),
        entry(50, 20, 200, 200, 0, 0, { state: 'cancelled', records_requeued: 7 }),
      ],
    })
    api.db.stats.set('again', stats(retried))
    await show(page, api, server, [retried])
    const bars = bar(page, 'again')
    await expect(bars).toHaveCount(5)
    await expect(bars.nth(0)).toHaveAccessibleName('orders_sync: First run, Partly failed, started 07:00, 20m 00s, 200 jobs, 12 failed')
    await expect(bars.nth(4)).toHaveAccessibleName('orders_sync: Retry 4 of 4, Completed, started 11:40, 15m 00s, 2 jobs')
    await expect(bars.nth(0).locator('u')).toBeVisible()
    await expect(bars.nth(4).locator('u')).toHaveCount(0)

    await bars.nth(1).hover()
    await expect(tip(page)).toHaveText('orders_syncPartly failedRetried08:40Retry1 of 4Took20m 00sJobs run again12Completed9Failed again3Whole run took1h 15m')
    await bars.nth(2).hover()
    await expect(tip(page)).toContainText('Jobs run again2Completed2Not retried1Whole')
    await bars.nth(3).hover()
    await expect(tip(page)).toContainText('Cancelled')
    await bars.nth(0).hover()
    await expect(tip(page)).toContainText('First run07:00Took20m 00sJobs200Completed188Failed12')

    await bars.nth(1).click()
    await page.getByRole('link', { name: 'Open run' }).click()
    const rows = page.getByRole('region', { name: 'Retries' }).getByRole('row')
    await expect(rows).toHaveCount(6)
    await expect(rows.nth(1)).toHaveText(/^First run.*20m 00s20018812$/)
    await expect(rows.nth(2)).toHaveText(/^Retry 1all failed jobs.*20m 00s1293$/)
    await expect(rows.nth(3)).toHaveText(/^Retry 22 of 3 failed jobs.*10m 00s220$/)
    await expect(rows.nth(4)).toHaveText(/^Retry 3only KeyError, cancelled.*10m 00s110$/)
    await expect(rows.nth(5)).toHaveText(/^Retry 47 failed records.*15m 00s220$/)
  })

  test('that was retried often, and again a day later, says of one bar only what it stands for', async ({ page, api, server }) => {
    const found = { state: 'failed', total_jobs: 10, jobs_completed: 6, jobs_failed: 4, jobs_running: 0, jobs_requeued: 4, records_requeued: 0, error_type: null }
    const often = [4300, 4298, 4296, 4294, 4292, 4290, 4288].map((m) => ({ ended_at: at(m), reopened_at: at(m - 1), ...found }))
    const idle_periods = [...often, { ended_at: at(4280), reopened_at: at(20), ...found }]
    api.db.history = history()
    await show(page, api, server, [run('often', 4310, 10, { idle_periods })], '/?last=2592000000')
    const bars = bar(page, 'often')
    await expect(bars).toHaveCount(2)
    await expect(bars.nth(0)).toHaveAccessibleName(/^orders_sync: Partly failed, .* to .*, 4 failed$/)
    await bars.nth(0).hover()
    await expect(tip(page)).toHaveText(/^orders_syncPartly failedFrom.*To.*Jobs10 of 10Failed jobs4$/)
    await bars.nth(1).hover()
    await expect(tip(page)).toContainText('Retry8 of 8')
  })

  test('is red only as far as its jobs failed, when the others went well', async ({ page, api, server }) => {
    const partly = (id: string, jobs_failed: number, began = 300, ended = 100) => run(id, began, ended, { pipeline_name: id, state: 'failed', total_jobs: 1000, jobs_completed: 1000 - jobs_failed, jobs_failed })
    await show(page, api, server, [partly('few', 4), partly('half', 500), partly('brief', 4, 60, 50), partly('tiny', 4, 60, 57), run('cut', 300, 100, { pipeline_name: 'cut', state: 'failed', total_jobs: 1000, jobs_completed: 500, jobs_failed: 4 })])
    const red = async (id: string) => (await bar(page, id).locator('u').boundingBox())!.width / (await boxOf(page, id)).width
    await expect(bar(page, 'few')).toHaveClass(/rt-partial/)
    await expect(bar(page, 'few')).toHaveAccessibleName('few: Partly failed, started 07:00, 3h 20m, 1,000 jobs, 4 failed')
    await expect(bar(page, 'few')).toHaveText('4 failed')
    // Four of a thousand is less than a pixel: still there to see.
    expect((await bar(page, 'few').locator('u').boundingBox())!.width).toBe(6)
    expect(await red('half')).toBeCloseTo(0.5, 2)
    await expect(bar(page, 'brief')).toHaveText('')
    await expect(bar(page, 'brief').locator('u')).toBeVisible()
    // The narrowest bar is mostly green too.
    expect((await boxOf(page, 'tiny')).width).toBeLessThan(8)
    expect(await red('tiny')).toBeCloseTo(0.4, 1)
    // Half its jobs never ran: that run failed as a whole.
    await expect(bar(page, 'cut')).toHaveClass(/rt-failed/)

    await bar(page, 'few').hover()
    await expect(tip(page)).toContainText('Partly failed')
    await expect(tip(page)).toContainText('Failed jobs4')
    await bar(page, 'few').click()
    await expect(page.getByRole('complementary', { name: 'Run of few' })).toContainText('Partly failed')

    await expect(legend(page, 'Partly failed')).toHaveText('Partly failed 4')
    await legend(page, 'Partly failed').click()
    await expect(bar(page, 'few')).toHaveCount(0)
    await expect(bar(page, 'cut')).toBeVisible()
  })

  test('leaves the legend clear of the note beside it, with a run panel open too', async ({ page, api, server }) => {
    await page.setViewportSize({ width: 1440, height: 900 })
    // A length in view as long as they get: "177 runs · 17.4 minutes in view".
    await show(page, api, server, Array.from({ length: 177 }, (_, i) => run(`n${i}`, 16 - i / 20, 15 - i / 20)))
    await row(page, 'orders_sync').getByRole('button').first().click()
    await expect(timeline(page)).toContainText('minutes in view')
    await page.locator('[data-run]').first().click()
    await expect(page.getByRole('complementary', { name: /^Run of/ })).toBeVisible()
    const note = timeline(page).locator('[data-slot=card-description]')
    const words = () => note.evaluate((el) => { const r = document.createRange(); r.selectNodeContents(el); return r.getBoundingClientRect().right })
    await expect.poll(async () => (await timeline(page).locator('.rt-legend').boundingBox())!.x - (await words())).toBeGreaterThan(0)
  })

  test('is an empty outline when there was nothing to run, and its row says so', async ({ page, api, server }) => {
    const none = (id: string, began: number, ended: number, pipeline_name: string) => run(id, began, ended, { pipeline_name, total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, plan_complete: true, records_out: 0 })
    await show(page, api, server, [
      none('wide', 300, 200, 'nothing'),
      none('brief', 100, 99.9, 'nothing'),
      run('full', 300, 200, { pipeline_name: 'mixed' }),
      none('gap', 100, 99.9, 'mixed'),
      ...Array.from({ length: 20 }, (_, i) => none(`n${i}`, 119.5 - i / 5, 119.5 - i / 5 - 1 / 60, 'often')),
    ])
    await expect(bar(page, 'wide')).toHaveClass(/rt-empty/)
    await expect(bar(page, 'wide')).toHaveText('No jobs')
    await expect(bar(page, 'wide')).toHaveAccessibleName('nothing: No jobs, started 07:00, 1h 40m')
    await expect(bar(page, 'brief')).toHaveText('')
    await expect(bar(page, 'full')).toHaveClass(/rt-completed/)
    await expect(row(page, 'nothing').locator('.rt-end')).toHaveText('No jobs')
    await expect(row(page, 'mixed').locator('.rt-end')).toHaveText('100%')
    await expect(legend(page, 'No jobs')).toHaveText('No jobs 23')

    const block = row(page, 'often').getByRole('button')
    await expect(block).toHaveClass(/rt-empty/)
    await expect(block).toHaveAccessibleName('often: 20 runs from 10:00, 0 failed, 20 without jobs. Zoom in on them')
    await block.hover()
    await expect(tip(page)).toContainText('Runs without jobs20')
    await bar(page, 'wide').hover()
    await expect(tip(page)).toContainText('No jobs')
    await expect(tip(page)).not.toContainText('Completed')

    await legend(page, 'No jobs').click()
    await expect(row(page, 'nothing')).toHaveCount(0)
    await expect(bar(page, 'full')).toBeVisible()
  })

  test('counts the jobs of a run under way as far as it has room, and says when it will be done', async ({ page, api, server }) => {
    const rows = [
      run('wide', 200, null, { pipeline_name: 'wide', total_jobs: 1000, jobs_completed: 400 }),
      run('mid', 50, null, { pipeline_name: 'mid', total_jobs: 1000, jobs_completed: 250, jobs_failed: 5 }),
      run('small', 5, null, { pipeline_name: 'small', total_jobs: 10, jobs_completed: 5 }),
      run('slow', 45, null, { pipeline_name: 'slow', total_jobs: 1000, jobs_completed: 45 }),
      // From before a run's start was kept: it counts from its creation.
      run('old', 45, null, { pipeline_name: 'old', started_at: null, total_jobs: 100, jobs_completed: 50 }),
      run('soon', 40, null, { pipeline_name: 'soon', total_jobs: 41, jobs_completed: 40 }),
    ]
    const rates = { wide: 20, mid: 25, slow: 1, soon: 60, small: 1, old: 5 }
    for (const r of rows) api.db.stats.set(r.execution_id, stats(r, { jobs_per_minute: Array<number>(30).fill(rates[r.execution_id as keyof typeof rates]) }))
    await show(page, api, server, rows)
    await expect(bar(page, 'wide')).toHaveText('400 / 1,000')
    await expect(bar(page, 'mid')).toHaveText('25%')
    await expect(bar(page, 'small')).toHaveText('')
    // A run with failed jobs that goes on is marked.
    await expect(bar(page, 'mid').locator('u')).toBeAttached()
    await expect(bar(page, 'wide').locator('u')).toHaveCount(0)
    // 600 left at 20 a minute; at 1 a minute it ends past the edge.
    await expect(row(page, 'wide').locator('.rt-eta')).toHaveCount(1)
    await expect(row(page, 'slow').locator('.rt-eta')).toHaveText(/^until Tomorrow 03:55$/)
    await expect(row(page, 'mid').locator('.rt-eta')).toBeVisible()
    await expect(row(page, 'soon').locator('.rt-eta')).toHaveCount(0)
    await expect(row(page, 'old').locator('.rt-eta')).toBeVisible()
    const axis = await axisOf(page)
    const eta = (await row(page, 'mid').locator('.rt-eta').boundingBox())!
    expect(Math.abs(eta.x + eta.width - axis.x(NOW + 29.8 * MIN))).toBeLessThan(2)
  })

  test('has a lane of its own while others of its pipeline are under way, four at most', async ({ page, api, server }) => {
    await show(page, api, server, [run('a', 300, 100), run('b', 280, 90), run('c', 80, 40), ...[1, 2, 3, 4, 5].map((n) => run(`x${n}`, 300 - n, 100, { pipeline_name: 'busy' }))])
    const [a, b, c] = [await boxOf(page, 'a'), await boxOf(page, 'b'), await boxOf(page, 'c')]
    expect(b.y).toBeGreaterThanOrEqual(a.y + a.height)
    expect(c.y).toBe(a.y)
    const tops = await Promise.all([1, 2, 3, 4, 5].map(async (n) => (await boxOf(page, `x${n}`)).y))
    expect(new Set(tops).size).toBe(4)
    expect(tops[4]).toBe(tops[3])
  })

  test('is told about under the pointer, and no longer once it leaves', async ({ page, api, server }) => {
    await show(page, api, server, [
      run('a', 300, 200, { jobs_completed: 8, jobs_failed: 2, state: 'failed', triggered_by: 'schedule', records_out: 12_345 }),
      run('b', 60, null, { pipeline_name: 'unplanned', total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, plan_complete: false, records_out: null, records_in: null, records_skipped: null, records_deduplicated: null }),
    ])
    await bar(page, 'a').hover()
    await expect(tip(page)).toContainText('orders_sync')
    await expect(tip(page)).toContainText('Failed')
    await expect(tip(page)).toContainText('Started07:00, schedule')
    await expect(tip(page)).toContainText('Took1h 40m')
    await expect(tip(page)).toContainText('Jobs10 of 10')
    await expect(tip(page)).toContainText('Failed jobs2')
    await expect(tip(page)).toContainText('Records out12.3k')
    await bar(page, 'b').hover()
    await expect(tip(page)).toContainText('Running for1h 00m')
    await expect(tip(page)).toContainText('JobsPlanning jobs…')
    await expect(tip(page)).not.toContainText('Records out')
    await page.mouse.move(5, 5)
    await expect(tip(page)).toBeHidden()
    await expect(page.locator('.rt-cross')).toHaveCount(0)
  })

  test('is told about above the pointer low on the page, and inside its right edge', async ({ page, api, server }) => {
    const names = Array.from({ length: 16 }, (_, i) => `p${String(i).padStart(2, '0')}`)
    await show(page, api, server, names.map((n) => run(n, 40, null, { pipeline_name: n })))
    await bar(page, 'p15').scrollIntoViewIfNeeded()
    await page.evaluate(() => window.scrollTo(0, 0))
    // The lowest bar that is on the screen.
    const boxes = await Promise.all(names.map((n) => boxOf(page, n)))
    const low = boxes.filter((b) => b.y + b.height < 700).at(-1)!
    expect(low.y).toBeGreaterThan(720 * 0.6)
    await page.mouse.move(low.x + low.width / 2, low.y + low.height / 2)
    await expect(tip(page)).toBeVisible()
    const told = (await tip(page).boundingBox())!
    expect(told.y + told.height).toBeLessThanOrEqual(low.y + low.height / 2)
    expect(told.x + told.width).toBeLessThanOrEqual(1280)
  })
})

test.describe('many short runs', () => {
  /** Twenty runs of a second, 12 s apart, from two hours ago. */
  const burst = (pipeline_name: string, stateOf: (i: number) => ExecutionRow['state'], failed = 10) =>
    Array.from({ length: 20 }, (_, i) =>
      run(`${pipeline_name}-${i}`, 119.5 - i / 5, 119.5 - i / 5 - 1 / 60, { pipeline_name, state: stateOf(i), jobs_completed: { completed: 10, failed: 10 - failed }[stateOf(i) as string] ?? 8, jobs_failed: stateOf(i) === 'failed' ? failed : 0 }),
    )

  test('are one block that says how many and how they went, and zooms in on them', async ({ page, api, server }) => {
    await show(page, api, server, [
      ...burst('orders_sync', (i) => (i === 3 ? 'failed' : i === 4 ? 'cancelled' : 'completed')),
      ...burst('billing', () => 'failed'),
      ...burst('crm_sync', () => 'cancelled'),
    ])
    const block = row(page, 'orders_sync').getByRole('button')
    await expect(block).toHaveCount(1)
    await expect(block).toHaveText('20')
    await expect(block).toHaveAccessibleName('orders_sync: 20 runs from 10:00, 1 failed, 1 cancelled. Zoom in on them')
    await expect(block).toHaveClass(/rt-completed/)
    await expect(block.locator('u')).toBeAttached()
    await expect(row(page, 'billing').getByRole('button')).toHaveClass(/rt-failed/)
    await expect(row(page, 'crm_sync').getByRole('button')).toHaveClass(/rt-cancelled/)
    await expect(row(page, 'crm_sync').getByRole('button')).toHaveAccessibleName(/, 0 failed, 20 cancelled\. /)

    await block.hover()
    await expect(tip(page)).toContainText('Runs20')
    await expect(tip(page)).toContainText('Failed runs1')
    await expect(tip(page)).toContainText('Cancelled runs1')
    await expect(tip(page)).toContainText('Jobs finished198')
    await expect(tip(page)).toContainText('From10:00')
    await expect(tip(page)).toContainText('To10:04')
    await expect(tip(page)).toContainText('Click to zoom in on them')

    await block.click()
    await expect(row(page, 'orders_sync').getByRole('button')).toHaveCount(20)
    await expect(range(page)).toHaveText('Today 10:00 to 10:04')
    await expect(bar(page, 'orders_sync-3')).toHaveAccessibleName(/: Failed, started 10:01, 1s, 10 jobs, 10 failed$/)
  })

  test('that failed in part are a green block with a red foot, which says so', async ({ page, api, server }) => {
    await show(page, api, server, burst('orders_sync', () => 'failed', 1))
    const block = row(page, 'orders_sync').getByRole('button')
    await expect(block).toHaveClass(/rt-completed/)
    await expect(block.locator('u')).toBeAttached()
    await expect(block).toHaveAccessibleName('orders_sync: 20 runs from 10:00, 0 failed, 20 partly failed. Zoom in on them')
    await block.hover()
    await expect(tip(page)).toContainText('Partly failed runs20')
    await expect(tip(page)).not.toContainText('Failed runs')
  })

  test('that all went well are said to have, with none failed or cancelled', async ({ page, api, server }) => {
    await show(page, api, server, burst('orders_sync', () => 'completed'))
    const block = row(page, 'orders_sync').getByRole('button')
    await expect(block).toHaveAccessibleName('orders_sync: 20 runs from 10:00, 0 failed. Zoom in on them')
    await block.hover()
    await expect(tip(page)).toContainText('Runs20')
    await expect(tip(page)).not.toContainText('Failed runs')
    await expect(tip(page)).not.toContainText('Cancelled runs')
  })

  test('all day long are blocks beside each other, none over another', async ({ page, api, server }) => {
    await show(page, api, server, Array.from({ length: 180 }, (_, i) => run(`r${String(i).padStart(3, '0')}`, 2 + i * 1.9, 1.9 + i * 1.9)))
    await expect(legend(page, 'Completed')).toHaveText('Completed 180')
    const boxes = await row(page, 'orders_sync').locator('.rt-bar').evaluateAll((all) => all.map((b) => b.getBoundingClientRect()).map((b) => [b.left, b.right]))
    expect(boxes.length).toBeGreaterThan(5)
    expect(boxes.length).toBeLessThan(60)
    for (let i = 1; i < boxes.length; i++) expect(boxes[i][0]).toBeGreaterThan(boxes[i - 1][1])
  })
})

test.describe('a click on many runs', () => {
  /** `n` runs of a second, `every` seconds apart, from two hours ago. */
  const burst = (n: number, every: number) => Array.from({ length: n }, (_, i) => run(`b-${i}`, 120 - (i * every) / 60, 120 - (i * every + 1) / 60))

  test('takes their card away with them, and leaves the keys to the timeline', async ({ page, api, server }) => {
    await show(page, api, server, burst(20, 12))
    const block = row(page, 'orders_sync').getByRole('button')
    await block.click()
    await expect(row(page, 'orders_sync').getByRole('button')).toHaveCount(20)
    const axis = await axisOf(page)
    await page.mouse.move(axis.left + 30, axis.y + 10, { steps: 3 })
    await expect(page.locator('.rt-cross')).toBeVisible()
    await expect(tip(page)).toHaveCount(0)

    await expect(plot(page)).toBeFocused()
    await page.keyboard.press('0')
    await expect(range(page)).toHaveText('Last 6 hours')
    // With the keys alone too.
    await block.focus()
    await page.keyboard.press('Enter')
    await expect(row(page, 'orders_sync').getByRole('button')).toHaveCount(20)
    await expect(plot(page)).toBeFocused()
  })

  test('takes their card away also when the whole row goes', async ({ page, api, server }) => {
    await show(page, api, server, [...burst(20, 12), run('other', 60, 30, { pipeline_name: 'billing', state: 'failed' })])
    await row(page, 'orders_sync').getByRole('button').hover()
    await expect(tip(page)).toBeVisible()
    await legend(page, 'Completed').evaluate((el: HTMLElement) => el.click())
    await expect(row(page, 'orders_sync')).toHaveCount(0)
    await expect(tip(page)).toHaveCount(0)
  })

  test('twice zooms in on them once, and not out again from the empty place that is left', async ({ page, api, server }) => {
    // The middle of the block is empty, once it is zoomed in on.
    await show(page, api, server, [...burst(10, 5), ...burst(10, 5).map((_, i) => run(`c-${i}`, 107 - i / 12, 107 - i / 12 - 1 / 60))])
    await page.locator('.rt-bar.is-many').dblclick()
    await expect(timeline(page)).toContainText(/1[56](\.\d)? minutes in view/)
  })

  test('twice does not list them, where the zoom leaves them one bar in the same place', async ({ page, api, server }) => {
    // In the middle of the plot, so the group is under the pointer after the zoom too.
    await show(page, api, server, Array.from({ length: 16 }, (_, i) => run(`m-${i}`, 150 - i / 120, 150 - (i + 2) / 120)))
    const block = page.locator('.rt-bar.is-many')
    await block.dblclick()
    await expect(page).toHaveURL(/#\/\?from=\d+&to=\d+$/)
    await expect(timeline(page)).toContainText('2 minutes in view')
    // A click of its own does.
    await block.click()
    await expect(page.getByRole('heading', { name: 'Executions', level: 1 })).toBeVisible()
  })

  test('twice opens nothing that comes to lie there', async ({ page, api, server }) => {
    // Another run is where the block was, once it is zoomed in on.
    await show(page, api, server, [...burst(20, 12), run('long', 119.9, 115)])
    const block = page.locator('.rt-bar.is-many')
    await block.dblclick()
    await expect(range(page)).toHaveText(/^Today (09:59|10:00) to 10:0[45]$/)
    await expect(page.getByRole('button', { name: 'Back to the previous range' })).toBeEnabled()
    await page.getByRole('button', { name: 'Back to the previous range' }).click()
    await expect(range(page)).toHaveText('Last 6 hours')
    await expect(page.getByRole('complementary', { name: /^Run of/ })).toHaveCount(0)
  })

  test('leads to the list of them where the zoom cannot tell them apart', async ({ page, api, server }) => {
    api.db.history = null
    await show(page, api, server, [...burst(16, 0.5), run('before', 121, 120.5), run('after', 119, 118), run('theirs', 120, 119, { pipeline_name: 'billing' })], `/?from=${NOW - 122 * MIN}&to=${NOW - 117 * MIN}`)
    const block = page.locator('.rt-bar.is-many')
    await expect(block).toHaveAccessibleName('orders_sync: 16 runs from 10:00, 0 failed. Zoom in on them')
    await block.click()
    await expect(timeline(page)).toContainText('2 minutes in view')
    await expect(block).toHaveAccessibleName('orders_sync: 16 runs from 10:00, 0 failed. List them')
    await block.hover()
    await expect(tip(page)).toContainText('Click to list them')
    // Back leads to this zoom once the address holds it.
    await expect(page).toHaveURL(new RegExp(`from=(?!${NOW - 122 * MIN}&)`))
    await block.click()
    await expect(page.getByRole('heading', { name: 'Executions', level: 1 })).toBeVisible()
    await expect(page.getByText('1–15 of 16 runs')).toBeVisible()
    await expect(page.getByText('Today 10:00:00 to Today 10:00:07')).toBeVisible()
    await page.goBack()
    await expect(timeline(page)).toContainText('2 minutes in view')
  })
})

test.describe('the rows', () => {
  const project = (api: FakeApi) => {
    api.db.pipelines = [
      listedPipeline({ name: 'orders_sync', folder: 'sales' }),
      listedPipeline({ name: 'returns', folder: 'sales' }),
      listedPipeline({ name: 'invoices', folder: 'finance' }),
      listedPipeline({ name: 'archive', folder: 'finance' }),
      listedPipeline({ name: 'crm_sync', folder: 'crm' }),
    ]
  }
  const runs = () => [
    run('ok', 300, 280, { pipeline_name: 'orders_sync' }),
    run('bad', 200, 180, { pipeline_name: 'returns', state: 'failed', jobs_completed: 6, jobs_failed: 4 }),
    run('late', 170, 150, { pipeline_name: 'returns' }),
    run('inv', 100, 90, { pipeline_name: 'invoices' }),
    run('arc', 100, null, { pipeline_name: 'archive', jobs_completed: 3 }),
    run('crm', 100, 90, { pipeline_name: 'crm_sync' }),
    run('gone', 100, 90, { pipeline_name: 'a_deleted_one' }),
  ]
  const order = (page: Page) => page.locator('[data-folder], [data-pipeline]').evaluateAll((all) => all.map((r) => (r as HTMLElement).dataset.folder ?? (r as HTMLElement).dataset.pipeline))
  const end = (page: Page, pipeline: string) => row(page, pipeline).locator('.rt-end')

  test('have what failed first, then what runs, then the names, folders and those in none alike', async ({ page, api, server }) => {
    project(api)
    await show(page, api, server, runs())
    await expect.poll(() => order(page)).toEqual(['sales', 'returns', 'orders_sync', 'finance', 'archive', 'invoices', 'a_deleted_one', 'crm', 'crm_sync'])
    await expect(end(page, 'returns')).toHaveText('480%')
    await expect(end(page, 'orders_sync')).toHaveText('100%')
    // The folder's are those of its pipelines.
    await expect(folder(page, 'sales').locator('.rt-end')).toHaveText('486.6%')
    await expect(row(page, 'returns').getByRole('link', { name: 'returns' })).toHaveAttribute('href', '#/pipelines/returns')
  })

  test('of a closed folder are one line of when they ran, after a reload too', async ({ page, api, server }) => {
    project(api)
    await show(page, api, server, runs())
    const sales = page.getByRole('button', { name: 'sales, 2 pipelines' })
    await expect(sales).toHaveAttribute('aria-expanded', 'true')
    await expect(folder(page, 'sales').locator('.rt-strip')).toHaveCount(0)
    await sales.click()
    await expect(row(page, 'returns')).toHaveCount(0)
    await expect(row(page, 'invoices')).toBeVisible()
    await expect(folder(page, 'sales').locator('.rt-strip.rt-partial')).toHaveCount(1)
    await expect(folder(page, 'sales').locator('.rt-strip.rt-completed')).toHaveCount(2)

    await page.reload()
    await expect(sales).toHaveAttribute('aria-expanded', 'false')
    await expect(row(page, 'returns')).toHaveCount(0)
    await sales.click()
    await expect(row(page, 'returns')).toBeVisible()
  })

  test('close and open together', async ({ page, api, server }) => {
    project(api)
    await show(page, api, server, runs())
    await page.getByRole('button', { name: 'Close all folders' }).click()
    await expect.poll(() => order(page)).toEqual(['sales', 'finance', 'a_deleted_one', 'crm'])
    await page.getByRole('button', { name: 'Open all folders' }).click()
    await expect.poll(() => order(page)).toHaveLength(9)
  })

  test('of a closed folder put the runs that touch together', async ({ page, api, server }) => {
    project(api)
    await show(page, api, server, [run('a', 300, 200, { pipeline_name: 'orders_sync' }), run('b', 250, 150, { pipeline_name: 'returns' }), run('c', 240, 230, { pipeline_name: 'returns' }), run('d', 60, 30, { pipeline_name: 'orders_sync' })])
    await page.getByRole('button', { name: 'sales, 2 pipelines' }).click()
    const strips = folder(page, 'sales').locator('.rt-strip')
    await expect(strips).toHaveCount(2)
    const axis = await axisOf(page)
    const first = (await strips.first().boundingBox())!
    expect(Math.abs(first.x - axis.x(NOW - 5 * HOUR))).toBeLessThan(2)
    expect(Math.abs(first.x + first.width - axis.x(NOW - 2.5 * HOUR))).toBeLessThan(2)
  })

  test('are all open when what the browser kept cannot be read', async ({ page, api, server }) => {
    await page.addInitScript(() => localStorage.setItem('reflowfy.overview.closed-folders', '{not json'))
    project(api)
    await show(page, api, server, runs())
    await expect(row(page, 'returns')).toBeVisible()
  })

  test('are filtered by name or folder, in closed folders too', async ({ page, api, server }) => {
    project(api)
    await show(page, api, server, runs())
    await page.getByRole('button', { name: 'finance, 2 pipelines' }).click()
    await filter(page).fill('  FINANCE ')
    await expect.poll(() => order(page)).toEqual(['finance', 'archive', 'invoices'])
    await expect(page.getByRole('button', { name: 'finance, 2 pipelines' })).toBeDisabled()
    await expect(timeline(page)).toContainText('2 runs ·')
    await filter(page).fill('s')
    // One folder is found by its name, the others by a pipeline's.
    await expect.poll(() => order(page)).toEqual(['sales', 'returns', 'orders_sync', 'crm', 'crm_sync', 'finance', 'invoices'])
    await expect(page.getByRole('button', { name: 'Close all folders' })).toBeDisabled()
    await filter(page).fill('nothing like it')
    await expect(timeline(page)).toContainText('No run in this range matches the filters. Zoom out or go back to live.')
    await filter(page).fill('')
    await expect(row(page, 'invoices')).toHaveCount(0)
    await expect(row(page, 'returns')).toBeVisible()
  })

  test('lose the runs of a state the legend turns off, and keep their numbers', async ({ page, api, server }) => {
    project(api)
    await show(page, api, server, runs())
    await expect(legend(page, 'Completed')).toHaveAttribute('aria-pressed', 'true')
    await expect(legend(page, 'Completed')).toHaveAttribute('title', 'Hide completed runs')
    await legend(page, 'Completed').click()
    await expect(legend(page, 'Completed')).toHaveAttribute('title', 'Show completed runs')
    await expect(row(page, 'orders_sync')).toHaveCount(0)
    await expect(bar(page, 'late')).toHaveCount(0)
    await expect(bar(page, 'bad')).toBeVisible()
    await expect(end(page, 'returns')).toHaveText('480%')
    // How many there are is said of those that are hidden too.
    await expect(legend(page, 'Completed')).toHaveText('Completed 5')
    await legend(page, 'Partly failed').click()
    await legend(page, 'Running').click()
    await expect(timeline(page)).toContainText('No run in this range matches the filters.')
    await legend(page, 'Completed').click()
    await expect(bar(page, 'late')).toBeVisible()
  })

  test('far below the screen are left undrawn, as high as they are, until the page is scrolled to them', async ({ page, api, server }) => {
    const names = Array.from({ length: 60 }, (_, i) => `p${String(i).padStart(2, '0')}`)
    // Two at once in each, so a row is higher than one lane.
    await show(page, api, server, names.flatMap((n) => [run(`${n}-a`, 300, 100, { pipeline_name: n }), run(`${n}-b`, 280, 90, { pipeline_name: n })]))
    const last = row(page, 'p59')
    await expect(last).toHaveAttribute('data-away')
    await expect(row(page, 'p00')).not.toHaveAttribute('data-away')
    const height = async (name: string) => (await row(page, name).boundingBox())!.height
    expect(await height('p59')).toBe(await height('p00'))
    await last.scrollIntoViewIfNeeded()
    await expect(last).not.toHaveAttribute('data-away')
    await expect(row(page, 'p00')).toHaveAttribute('data-away')
    await bar(page, 'p59-b').click()
    await expect(page.getByRole('complementary', { name: 'Run of p59' })).toBeVisible()
  })

  test('are none in a range nothing ran in', async ({ page, api, server }) => {
    await show(page, api, server, [])
    await expect(timeline(page)).toContainText('No run in this range. Zoom out or go back to live.')
    await expect(timeline(page)).toContainText('0 runs · 7 hours in view')
  })
})

test.describe('scheduled runs', () => {
  const schedule = (over: Partial<typeof SCHEDULE>) => ({ ...SCHEDULE, last_triggered_at: null, next_run_at: at(-10), upcoming_runs: [], ...over })
  /** A cron that fires `minutes` after now, once a day. */
  const daily = (minutes: number) => {
    const d = new Date(NOW + minutes * MIN)
    return `${d.getUTCMinutes()} ${d.getUTCHours()} * * *`
  }

  test('are ahead of now, one by one or together, and say when and by which schedule', async ({ page, api, server }) => {
    api.db.schedules = [
      schedule({ pipeline_name: 'orders_sync', schedule_name: 'lunch', cron_expression: daily(30), next_run_at: at(-30) }),
      schedule({ pipeline_name: 'billing', schedule_name: 'often', cron_expression: '*/2 * * * *', next_run_at: at(-2) }),
      schedule({ pipeline_name: 'billing', schedule_name: 'too', cron_expression: daily(14), next_run_at: at(-14) }),
      schedule({ pipeline_name: 'resting', schedule_name: 'p', cron_expression: '* * * * *', paused: true }),
      schedule({ pipeline_name: 'dropped', schedule_name: 'd', cron_expression: '* * * * *', enabled: false }),
    ]
    await show(page, api, server, [])
    const one = row(page, 'orders_sync').getByRole('button')
    await expect(one).toHaveAccessibleName('orders_sync: scheduled at 12:30')
    const axis = await axisOf(page)
    expect(Math.abs((await one.boundingBox())!.x - axis.x(NOW + 30 * MIN))).toBeLessThan(2)
    await one.hover()
    await expect(tip(page)).toContainText('orders_syncScheduled12:30, in 30 minSchedulelunch')
    await one.click()
    await expect(range(page)).toHaveText('Last 6 hours')

    await expect(row(page, 'resting')).toHaveCount(0)
    await expect(row(page, 'dropped')).toHaveCount(0)
    await expect(legend(page, 'Scheduled')).toHaveText('Scheduled 32')

    const first = row(page, 'billing').getByRole('button').first()
    await expect(first).toHaveAccessibleName(/^billing: \d+ scheduled runs from 12:02$/)
    const n = Number(/(\d+) scheduled/.exec((await first.getAttribute('aria-label'))!)![1])
    await expect(first).toHaveText(String(n))
    await first.hover()
    await expect(tip(page)).toContainText(`Scheduled runs${n}First12:02, in 2 min`)
    await expect(tip(page)).toContainText(/Scheduleoften(, too)?$/)
    await first.click()
    await expect(range(page)).toHaveText('Today 11:59 to 12:30')
    await expect(row(page, 'billing').getByRole('button', { name: 'billing: scheduled at 12:04' })).toBeVisible()
  })

  test('of a cron only the manager can read are the times it named', async ({ page, api, server }) => {
    api.db.schedules = [
      schedule({ pipeline_name: 'named', schedule_name: 'last', cron_expression: '0 0 L * *', next_run_at: at(-20), upcoming_runs: [at(-20), at(-45), at(-600)] }),
      schedule({ pipeline_name: 'next', schedule_name: 'only', cron_expression: '0 0 L * *', next_run_at: at(-20) }),
      schedule({ pipeline_name: 'far', schedule_name: 'only', cron_expression: '0 0 L * *', next_run_at: at(-600) }),
    ]
    await show(page, api, server, [])
    await expect(row(page, 'named').getByRole('button')).toHaveCount(2)
    await expect(row(page, 'named').getByRole('button').last()).toHaveAccessibleName('named: scheduled at 12:45')
    await expect(row(page, 'next').getByRole('button')).toHaveAccessibleName('next: scheduled at 12:20')
    await expect(row(page, 'far')).toHaveCount(0)
  })

  test('are left out when the legend turns them off, or the filter does not name them', async ({ page, api, server }) => {
    api.db.schedules = [schedule({ pipeline_name: 'orders_sync', cron_expression: daily(30), next_run_at: at(-30) }), schedule({ pipeline_name: 'billing', cron_expression: daily(40), next_run_at: at(-40) })]
    await show(page, api, server, [run('a', 60, 30)])
    await expect(row(page, 'orders_sync').getByRole('button')).toHaveCount(2)
    await filter(page).fill('orders')
    await expect(legend(page, 'Scheduled')).toHaveText('Scheduled 1')
    await filter(page).fill('')
    await legend(page, 'Scheduled').click()
    await expect(row(page, 'billing')).toHaveCount(0)
    await expect(row(page, 'orders_sync').getByRole('button')).toHaveCount(1)
  })
})

test.describe('the pointer', () => {
  test('dragged across the plot zooms to what it crossed, either way', async ({ page, api, server }) => {
    await show(page, api, server, [run('a', 300, 100)])
    const axis = await axisOf(page)
    const y = axis.under
    await page.mouse.move(axis.x(NOW - 3 * HOUR), y)
    await expect(page.locator('.rt-cross')).toBeVisible()
    await expect(page.locator('.rt-over.is-axis')).toHaveText(/^(09:00|08:59)$/)
    await page.mouse.down()
    await page.mouse.move(axis.x(NOW - 3 * HOUR) + 3, y)
    await expect(page.locator('.rt-brush')).toHaveCount(0)
    await page.mouse.move(axis.x(NOW - HOUR), y, { steps: 4 })
    await expect(page.locator('.rt-brush')).toBeVisible()
    await expect(page.locator('.rt-cross')).toHaveCount(0)
    await expect(page.locator('.rt-over.is-axis')).toHaveText(/^(09:00|08:59) – (11:00|10:59)$/)
    await page.mouse.up()
    await expect(range(page)).toHaveText(/^Today (09:00|08:59) to (11:00|10:59)$/)
    await expect(timeline(page)).toContainText('2 hours in view')
    // The drag crossed the bar, and did not open it.
    await expect(page.getByRole('complementary', { name: /^Run of/ })).toHaveCount(0)

    // From right to left, and off the end of the axis: until its end.
    await page.mouse.move(axis.left + axis.width / 2, y)
    await page.mouse.down()
    await page.mouse.move(axis.left - 60, y, { steps: 4 })
    await page.mouse.up()
    await expect(timeline(page)).toContainText('1 hour in view')
    await expect(range(page)).toHaveText(/^Today (09:00|08:59) to (10:00|09:59)$/)
  })

  test('that ends a drag on a bar does not open it, and the next click does', async ({ page, api, server }) => {
    await show(page, api, server, [run('a', 300, 60)])
    const b = await boxOf(page, 'a')
    const y = b.y + b.height / 2
    await page.mouse.move(b.x + 40, y)
    await page.mouse.down()
    await page.mouse.move(b.x + b.width - 40, y, { steps: 4 })
    await expect(tip(page)).toHaveCount(0)
    await page.mouse.up()
    await expect(range(page)).toContainText(' to ')
    await expect(page.getByRole('complementary', { name: /^Run of/ })).toHaveCount(0)
    await bar(page, 'a').click()
    await expect(page.getByRole('complementary', { name: 'Run of orders_sync' })).toBeVisible()
  })

  test('does not zoom when the drag is given up, comes back, or is not a drag', async ({ page, api, server }) => {
    await show(page, api, server, [run('a', 300, 100)])
    const axis = await axisOf(page)
    const from = async (x: number, y = axis.under, button: 'left' | 'right' = 'left') => {
      await page.mouse.move(x, y)
      await page.mouse.down({ button })
      await page.mouse.move(x + 150, y, { steps: 3 })
    }
    const mid = axis.left + 200
    // Escape.
    await from(mid)
    await expect(page.locator('.rt-brush')).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(page.locator('.rt-brush')).toHaveCount(0)
    await page.mouse.up()
    await expect(range(page)).toHaveText('Last 6 hours')
    // Back to where it began.
    await from(mid)
    await page.mouse.move(mid + 2, axis.under, { steps: 3 })
    await page.mouse.up()
    await expect(range(page)).toHaveText('Last 6 hours')
    // Another button, the names beside the plot, and the filter.
    await from(mid, axis.under, 'right')
    await expect(page.locator('.rt-brush')).toHaveCount(0)
    await page.mouse.up({ button: 'right' })
    const name = (await row(page, 'orders_sync').locator('.rt-name').boundingBox())!
    await from(name.x + name.width - 20, name.y + name.height - 3)
    await expect(page.locator('.rt-brush')).toHaveCount(0)
    await page.mouse.up()
    // The browser takes the pointer away: only its event says so.
    await from(mid)
    await plot(page).dispatchEvent('pointercancel')
    await expect(page.locator('.rt-brush')).toHaveCount(0)
    await page.mouse.up()
    await expect(range(page)).toHaveText('Last 6 hours')
  })

  test('let go outside the plot before it is a drag, draws no range when it comes back', async ({ page, api, server }) => {
    await show(page, api, server, [run('a', 300, 100)])
    const axis = await axisOf(page)
    await page.mouse.move(axis.left + 150, axis.y + 10)
    await page.mouse.down()
    await page.mouse.move(axis.left + 150, axis.y - 30, { steps: 4 })
    await page.mouse.up()
    await page.mouse.move(axis.left + 350, axis.y + 15, { steps: 5 })
    await expect(page.locator('.rt-cross')).toBeVisible()
    await expect(page.locator('.rt-brush')).toHaveCount(0)
  })

  test('twice on an empty place zooms out around it, on a bar does not', async ({ page, api, server }) => {
    await show(page, api, server, [run('a', 180, 100)], `/?from=${NOW - 4 * HOUR}&to=${NOW - HOUR}`)
    const axis = await axisOf(page, NOW - 4 * HOUR, NOW - HOUR)
    await page.mouse.dblclick(axis.x(NOW - 2.5 * HOUR), axis.y + axis.height / 2)
    await expect(timeline(page)).toContainText('6 hours in view')
    await expect(range(page)).toHaveText(/^Today (06:30|06:29) to (12:30|12:29)$/)
    await bar(page, 'a').dblclick()
    await expect(page.getByRole('complementary', { name: 'Run of orders_sync' })).toBeVisible()
    await expect(timeline(page)).toContainText('6 hours in view')
    const name = (await row(page, 'orders_sync').locator('.rt-name').boundingBox())!
    await page.mouse.dblclick(name.x + name.width - 10, name.y + name.height - 3)
    await expect(timeline(page)).toContainText('6 hours in view')
  })

  test('says the second it is at in a short range, inside the edges of the axis', async ({ page, api, server }) => {
    await show(page, api, server, [run('a', 180, 1)], `/?from=${NOW - 30 * MIN}&to=${NOW - 20 * MIN}`)
    const axis = await axisOf(page)
    const flag = page.locator('.rt-over.is-axis .rt-flag')
    await page.mouse.move(axis.left + axis.width / 2, axis.under)
    await expect(flag).toHaveText(/^11:(35:0[0-2]|34:5[89])$/)
    await page.mouse.move(axis.right - 1, axis.under)
    await expect(flag).toHaveText(/^11:39:5\d$/)
    const f = (await flag.boundingBox())!
    expect(f.x + f.width).toBeLessThanOrEqual(axis.right + 1)
    await page.mouse.move(axis.left + 1, axis.under)
    await expect(flag).toHaveText(/^11:30:0\d$/)
    expect((await flag.boundingBox())!.x).toBeGreaterThanOrEqual(axis.left - 1)
    // Over the names there is no time to tell.
    await page.mouse.move(axis.left - 30, axis.under)
    await expect(flag).toHaveCount(0)
  })
})

test.describe('the wheel', () => {
  test('with Ctrl zooms at the pointer, in and out, one step to undo', async ({ page, api, server }) => {
    await show(page, api, server, [run('a', 180, 170)])
    const b = await boxOf(page, 'a')
    await page.mouse.move(b.x + 1, b.y + 5)
    await page.keyboard.down('Control')
    for (let i = 0; i < 6; i++) await page.mouse.wheel(0, -100)
    await page.keyboard.up('Control')
    // Six times e^-0.24 of 7 hours.
    await expect(timeline(page)).toContainText('1.7 hours in view')
    // What was under the pointer still is.
    expect(Math.abs((await boxOf(page, 'a')).x - b.x)).toBeLessThan(3)
    await page.keyboard.down('Control')
    await page.mouse.wheel(0, 100)
    await page.keyboard.up('Control')
    await expect(timeline(page)).toContainText('2.1 hours in view')
    await page.getByRole('button', { name: 'Back to the previous range' }).click()
    await expect(range(page)).toHaveText('Last 6 hours')
    await expect(page.getByRole('button', { name: 'Back to the previous range' })).toBeDisabled()
  })

  test('with Shift, or sideways, moves in time and keeps the zoom', async ({ page, api, server }) => {
    await show(page, api, server, [run('a', 600, 590), run('b', 180, 170)])
    const axis = await axisOf(page)
    await page.mouse.move(axis.left + 100, axis.under)
    await page.keyboard.down('Shift')
    await page.mouse.wheel(0, -500)
    await page.keyboard.up('Shift')
    // 40% of seven hours.
    await expect(range(page)).toHaveText('Today 03:12 to 10:12')
    await page.mouse.wheel(250, 0)
    await expect(range(page)).toHaveText('Today 04:36 to 11:36')
    await expect(timeline(page)).toContainText('7 hours in view')
  })

  test('alone scrolls the page', async ({ page, api, server }) => {
    await show(page, api, server, Array.from({ length: 25 }, (_, i) => run(`r${i}`, 100, 60, { pipeline_name: `p${i}` })))
    const axis = await axisOf(page)
    await page.mouse.move(axis.left + 100, axis.under)
    const y = async () => (await page.locator('.rt-axis').boundingBox())!.y
    const before = await y()
    await page.mouse.wheel(0, 150)
    await expect.poll(y).toBeLessThan(before - 100)
    await expect(range(page)).toHaveText('Last 6 hours')
  })
})

test('years of history have an axis of whole months', async ({ page, api, server }) => {
  api.db.history = history({ status: historyStatus({ retention_days: 2000, max_range_days: 2000 }) })
  await show(page, api, server, [], `/?from=${NOW - 1500 * 24 * HOUR}&to=${NOW}`)
  await expect(timeline(page)).toContainText('days in view')
  const ticks = await plot(page).locator('.rt-tick').allInnerTexts()
  expect(ticks.length).toBeGreaterThan(3)
  expect(ticks.length).toBeLessThan(20)
})

test('the keys zoom, move and go back to live, unless they are typed or the browser\'s', async ({ page, api, server }) => {
  await show(page, api, server, [run('a', 180, 100)])
  const view = timeline(page)
  await bar(page, 'a').focus()
  await page.keyboard.press('+')
  await expect(view).toContainText('3.5 hours in view')
  await page.keyboard.press('=')
  await expect(view).toContainText('1.8 hours in view')
  await page.keyboard.press('-')
  await expect(range(page)).toHaveText('Today 09:00 to 12:30')
  await plot(page).focus()
  await page.keyboard.press('ArrowLeft')
  await expect(range(page)).toHaveText('Today 08:07 to 11:37')
  await page.keyboard.press('ArrowRight')
  await expect(range(page)).toHaveText('Today 09:00 to 12:30')
  for (const other of ['Alt+-', 'x', 'Escape']) await page.keyboard.press(other)
  await filter(page).pressSequentially('-0+')
  await expect(filter(page)).toHaveValue('-0+')
  await expect(range(page)).toHaveText('Today 09:00 to 12:30')
  await filter(page).fill('')
  await bar(page, 'a').focus()
  await page.keyboard.press('0')
  await expect(range(page)).toHaveText('Last 6 hours')
})

test.describe('in a zone that changes its clock', () => {
  test.use({ timezoneId: 'Europe/Berlin' })

  test('a long day is one day of the axis, and the times are the reader\'s', async ({ page, api, server }) => {
    // Sunday 25 October 2026 has 25 hours in Berlin.
    const now = Date.parse('2026-10-27T11:00:00Z')
    await stopClocks(page, api, now)
    api.db.history = history()
    api.db.executions = []
    await open(page, `/?from=${Date.parse('2026-10-22T10:00:00Z')}&to=${Date.parse('2026-10-28T10:00:00Z')}`, server)
    await expect(range(page)).toHaveText('22 Oct 12:00 to Tomorrow 11:00')
    const days = page.locator('.rt-axis .rt-tick')
    await expect(days.filter({ hasText: 'Oct' })).toHaveText(['23 Oct', '24 Oct', '25 Oct', '26 Oct', /27 Oct|28 Oct/, '28 Oct'].slice(0, await days.filter({ hasText: 'Oct' }).count()))
    const x = async (day: string) => (await days.filter({ hasText: day }).boundingBox())!.x
    const [a, b, c] = [await x('24 Oct'), await x('25 Oct'), await x('26 Oct')]
    expect((c - b) / (b - a)).toBeCloseTo(25 / 24, 1)
  })
})
