import type { Page } from '@playwright/test'
import type { ExecutionRow, JobsTimeline } from '../../../src/api/schema'
import { PIPELINE, SCHEDULE, errorGroup, errorHistory, execution, history, listedPipeline, pipelineHistory, stats, type FakeApi } from '../../fake/api'
import { expect, open, openPipelines, stopClocks, test, titled } from '../fixtures'

// Noon of a day without a change of the clock, by the reader's own clock whatever its zone.
const NOW = new Date(2026, 11, 17, 12, 0).getTime()
const MIN = 60_000
const HOUR = 60 * MIN
const DAY = 24 * HOUR
/** `minutes` before now, as the manager writes a time. */
const at = (minutes: number) => new Date(NOW - minutes * MIN).toISOString().replace('Z', '')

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
    records_out: 100,
    ...over,
  })

test.use({ seed: false })
test.beforeEach(({ page, api }) => stopClocks(page, api, NOW))

const panel = (page: Page, name: string) => page.getByRole('region', { name, exact: true })
const jobs = (page: Page) => panel(page, 'Jobs finished')
const timeline = (page: Page) => panel(page, 'Timeline')
const errors = (page: Page) => panel(page, 'Errors')
const button = (page: Page, name: string | RegExp) => page.getByRole('button', { name, exact: true })
const range = (page: Page) => page.locator('.range-button')
const bar = (page: Page, id: string) => page.locator(`[data-run="${id}"]`)
const row = (page: Page, pipeline: string) => page.locator(`[data-pipeline="${pipeline}"]`)
const tip = (page: Page) => page.locator('.rt-tip')
/** One of the four figures of “Jobs finished”: its name, number and what is said under it. */
const figure = (page: Page, name: string) => jobs(page).locator('dl > div').filter({ has: page.locator('dt', { hasText: name }) })
const quick = async (page: Page, name: string) => {
  await range(page).click()
  await button(page, name).click()
  await expect(range(page)).toHaveText(name)
}

const counts = (completed: number, failed: number, records_out = 0, deduplicated = 0) => ({ completed, failed, deduplicated, records_out })
const counted = (over: Partial<JobsTimeline>): JobsTimeline => ({
  since: at(360),
  until: at(0),
  step_seconds: 60,
  total: counts(0, 0),
  before: counts(0, 0),
  buckets: [],
  pipelines: [],
  ...over,
})

/** Clocks that go on from NOW, the page's by `pass`. */
async function goOn(page: Page, api: FakeApi) {
  let gone = 0
  const real = Date.now()
  Object.defineProperty(api, 'ahead', { get: () => NOW + gone - real, configurable: true })
  await page.clock.install({ time: NOW })
  return async (ms: number) => {
    gone += ms
    await page.clock.fastForward(ms)
  }
}

test.describe('jobs finished', () => {
  test('are the manager\'s count: of every job, by pipeline, and against as long before', async ({ page, api, server }) => {
    api.db.executions = [run('a', 100, 90), run('b', 100, 90, { pipeline_name: 'quiet' })]
    api.db.timeline = counted({
      total: counts(4980, 10, 70_000, 10),
      before: counts(2400, 100, 900),
      buckets: [
        { at: at(125), ...counts(1000, 0) },
        { at: at(124), ...counts(3000, 0, 0, 10) },
        { at: at(30), ...counts(980, 10) },
      ],
      pipelines: [{ pipeline: 'orders_sync', ...counts(990, 10, 70_000) }],
    })
    await open(page, '/', server)
    await titled(page, 'Overview')
    await expect(jobs(page)).toContainText('last 6 hours, all pipelines')
    await expect(figure(page, 'Finished')).toHaveText('Finished5,000100% more than the 6 hours before')
    await expect(figure(page, 'Succeeded')).toHaveText('Succeeded99.8%was 96%')
    await expect(figure(page, 'Failed')).toHaveText('Failed10was 100')
    await expect(figure(page, 'Records out')).toHaveText('Records out70kwas 900')
    await expect(row(page, 'orders_sync').locator('.rt-end')).toHaveText('1099%')
    // Under way in the range, and no job of it finished there.
    await expect(row(page, 'quiet').locator('.rt-end')).toHaveText('—')
    expect(api.sent('GET', /^\/stats\/timeline$/)[0].query).toEqual({ since: new Date(NOW - 6 * HOUR).toISOString(), step: '60' })

    // The minutes are put together into bars there is room for.
    const bars = jobs(page).locator('.jobs-bar')
    await expect(bars).toHaveCount(2)
    await expect(jobs(page)).toContainText('peak 4,010 per 10 minutes')
    await expect(bars.first().locator('i')).toHaveCount(0)
    await expect(bars.last().locator('i')).toHaveCount(1)
    await bars.first().hover()
    await expect(tip(page)).toHaveText('09:50 – 10:00Jobs finished4,010Failed0')
    await bars.last().hover()
    await expect(tip(page)).toHaveText('11:30 – 11:40Jobs finished990Failed10')
    await page.mouse.move(5, 5)
    await expect(tip(page)).toHaveCount(0)
  })

  test('are asked for again while the range follows the clock, and no more once it has passed', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.timeline = counted({ total: counts(5, 0) })
    await open(page, '/', server)
    const asked = () => api.sent('GET', /^\/stats\/timeline$/)
    await expect(figure(page, 'Finished')).toHaveText('Finished5')
    api.db.timeline = counted({ total: counts(8, 0) })
    await pass(10_500)
    await expect(figure(page, 'Finished')).toHaveText('Finished8')
    expect(Date.parse(asked().at(-1)!.query.since)).toBeGreaterThan(NOW - 6 * HOUR + 9000)

    await range(page).click()
    await page.getByRole('textbox', { name: 'From', exact: true }).fill('09:00')
    await page.getByRole('textbox', { name: 'To', exact: true }).fill('10:00')
    await button(page, 'Apply').click()
    await pass(300)
    await expect.poll(() => asked().at(-1)!.query).toEqual({ since: new Date(NOW - 3 * HOUR).toISOString(), until: new Date(NOW - 2 * HOUR).toISOString(), step: '10' })
    const n = asked().length
    await pass(30_000)
    await expect(range(page)).toHaveText('Today 09:00 to 10:00')
    expect(asked()).toHaveLength(n)
  })

  test('stay the count of the last range, faded, until the picked one is counted', async ({ page, api, server }) => {
    // By its run alone, spread evenly, two thirds of its jobs would be in the hour picked below.
    api.db.executions = [run('a', 180, 90, { total_jobs: 900, jobs_completed: 900 })]
    api.db.timeline = counted({
      total: counts(890, 10),
      before: counts(400, 50),
      buckets: [
        { at: at(170), ...counts(800, 0) },
        { at: at(130), ...counts(60, 10) },
        { at: at(30), ...counts(30, 0) },
      ],
      pipelines: [{ pipeline: 'orders_sync', ...counts(890, 10) }],
    })
    await open(page, '/', server)
    const body = jobs(page).locator('.jobs-body')
    const bars = jobs(page).locator('.jobs-bar')
    const ends = row(page, 'orders_sync').locator('.rt-end')
    await expect(figure(page, 'Finished')).toHaveText('Finished900100% more than the 6 hours before')
    await expect(bars).toHaveCount(3)

    const release = server.hold('GET', /^\/stats\/timeline$/)
    api.db.timeline = counted({ total: counts(65, 10), buckets: [{ at: at(130), ...counts(65, 10) }], pipelines: [{ pipeline: 'orders_sync', ...counts(65, 10) }] })
    await range(page).click()
    await page.getByRole('textbox', { name: 'From', exact: true }).fill('09:30')
    await page.getByRole('textbox', { name: 'To', exact: true }).fill('10:30')
    await button(page, 'Apply').click()
    await expect(range(page)).toHaveText('Today 09:30 to 10:30')
    await expect.poll(() => jobs(page).locator('.jobs-axis').textContent()).toContain('10:00')
    // No number of its own making; the bars it has of that hour are where they belong.
    await expect(figure(page, 'Finished')).toHaveText('Finished900100% more than the 6 hours before')
    await expect(ends).toHaveText('1098.8%')
    await expect(bars).toHaveCount(1)
    await expect(jobs(page)).toContainText('peak 70 per minute')
    await expect(body).toHaveAttribute('aria-busy', 'true')
    await expect(timeline(page)).toHaveAttribute('data-counting', '')

    release()
    await expect(figure(page, 'Finished')).toHaveText('Finished75')
    await expect(ends).toHaveText('1086.6%')
    await expect(body).toHaveAttribute('aria-busy', 'false')
    await expect(timeline(page)).not.toHaveAttribute('data-counting')
  })

  test('say which part of a newly picked range is not counted yet', async ({ page, api, server }) => {
    api.db.executions = [run('a', 180, 90)]
    api.db.timeline = counted({ total: counts(10, 0), buckets: [{ at: at(130), ...counts(10, 0) }] })
    await open(page, '/?from=' + (NOW - 3 * HOUR) + '&to=' + (NOW - HOUR), server)
    await expect(figure(page, 'Finished')).toHaveText('Finished10')
    const unknown = jobs(page).locator('.jobs-unknown')
    /** The uncounted parts, in percent of the chart. */
    const parts = () =>
      unknown.evaluateAll((all) =>
        all.map((e) => {
          const [box, chart] = [e.getBoundingClientRect(), e.parentElement!.getBoundingClientRect()]
          return [(box.left - chart.left) / chart.width, (box.right - chart.left) / chart.width].map((n) => Math.round(n * 100))
        }),
      )
    await expect(unknown).toHaveCount(0)

    let release = server.hold('GET', /^\/stats\/timeline$/)
    // Four hours, from 08:00 to 12:00: an hour more on either side.
    await button(page, 'Zoom out').click()
    await expect(jobs(page)).toContainText('counting…')
    expect(await parts()).toEqual([[0, 25], [75, 100]])
    await expect(jobs(page).locator('.jobs-bar')).toHaveCount(1)
    release()
    await expect(unknown).toHaveCount(0)
    await expect(jobs(page)).toContainText('peak 10 per')

    // Wholly before what was counted.
    release = server.hold('GET', /^\/stats\/timeline$/)
    await range(page).click()
    await page.getByRole('textbox', { name: 'From', exact: true }).fill('05:00')
    await page.getByRole('textbox', { name: 'To', exact: true }).fill('06:00')
    await button(page, 'Apply').click()
    await expect.poll(parts).toEqual([[0, 100]])
    release()
    await expect(unknown).toHaveCount(0)

    // And wholly after it.
    release = server.hold('GET', /^\/stats\/timeline$/)
    await quick(page, 'Last hour')
    await expect.poll(parts).toEqual([[0, 86]])
    // The same mark when its edge moves (a zoom, the clock), so it does not fade in again.
    await unknown.evaluate((e) => e.setAttribute('data-same', ''))
    await page.keyboard.press('Escape')
    await button(page, 'Zoom in').click()
    await expect(range(page)).toContainText(' to ')
    await expect(unknown).toHaveAttribute('data-same', '')
    release()
    await expect(unknown).toHaveCount(0)
  })

  test('have nothing to be compared with when the range before is purged, or nothing ran in it', async ({ page, api, server }) => {
    api.db.timeline = counted({ total: counts(5, 0), before: counts(0, 0) })
    await open(page, '/', server)
    await expect(figure(page, 'Finished')).toHaveText('Finished5')
    api.db.timeline = counted({ total: counts(7, 0), before: counts(9, 9) })
    await quick(page, 'Last 24 hours')
    await expect(figure(page, 'Finished')).toHaveText('Finished7')
    await expect.poll(() => api.sent('GET', /^\/stats\/timeline$/).at(-1)!.query.step).toBe('300')
  })

  test('are no number until the server has counted, whatever runs are in hand', async ({ page, api, server }) => {
    api.db.executions = [run('a', 180, 120, { jobs_completed: 7, jobs_failed: 3, state: 'failed' })]
    api.db.timeline = counted({ total: counts(1000, 880), pipelines: [{ pipeline: 'orders_sync', ...counts(1000, 880) }] })
    const release = server.hold('GET', /^\/stats\/timeline$/)
    await open(page, '/', server)
    await expect(bar(page, 'a')).toBeVisible()
    for (const name of ['Finished', 'Succeeded', 'Failed', 'Records out']) await expect(figure(page, name)).toHaveText(name)
    await expect(row(page, 'orders_sync').locator('.rt-end')).toHaveText('')
    await expect(jobs(page)).toContainText('counting…')
    await expect(jobs(page).locator('.jobs-unknown')).toHaveCount(1)
    release()
    await expect(figure(page, 'Failed')).toHaveText('Failed880')
    await expect(row(page, 'orders_sync').locator('.rt-end')).toHaveText('88053.1%')
    await expect(jobs(page).locator('.jobs-unknown')).toHaveCount(0)
  })

  test('that could not be counted are said so, and counted again, of past hours too', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.executions = [run('a', 180, 120)]
    api.db.timeline = counted({ total: counts(1000, 880) })
    const count = /^\/stats\/timeline$/
    let heal = api.fail('GET', count, 502, { detail: 'The manager is unavailable' })
    await open(page, `/?from=${NOW - 4 * HOUR}&to=${NOW - HOUR}`, server)
    await expect(jobs(page).getByRole('alert')).toHaveText('The jobs of this range could not be read: The manager is unavailable')
    await expect(figure(page, 'Finished')).toHaveText('Finished—')
    heal()
    await pass(10_500)
    await expect(figure(page, 'Finished')).toHaveText('Finished1,880')
    await expect(jobs(page).getByRole('alert')).toHaveCount(0)

    // A count that could not be read again stays, and is said to be the last one.
    await quick(page, 'Last hour')
    await pass(300)
    await expect(jobs(page).locator('.jobs-body')).toHaveAttribute('aria-busy', 'false')
    heal = api.fail('GET', count, 502, { detail: 'The manager is unavailable' })
    await pass(10_500)
    await expect(jobs(page).getByRole('alert')).toHaveText('The jobs of this range could not be read again: The manager is unavailable')
    await expect(figure(page, 'Finished')).toHaveText('Finished1,880')
    heal()
  })

  test('say when they are as many or fewer than before', async ({ page, api, server }) => {
    api.db.timeline = counted({ total: counts(50, 0), before: counts(200, 0) })
    await open(page, '/', server)
    await expect(figure(page, 'Finished')).toContainText('75% less than the 6 hours before')
    api.db.timeline = counted({ total: counts(50, 0), before: counts(45, 5) })
    await quick(page, 'Last hour')
    await expect(figure(page, 'Finished')).toContainText('same as the 1 hour before')
  })
})

test.describe('the errors of the range', () => {
  const groups = [
    errorGroup({ error_type: 'KeyError', count: 3, pipelines: ['orders_sync'], sample_error_message: "KeyError: 'id'", sample_job_id: 'j1', sample_execution_id: 'a', last_failed_at: at(30), over_time: [0, 4, 1] }),
    errorGroup({ error_type: 'SourceError', count: 1200, pipelines: ['billing', 'crm', 'eu', 'us'], sample_error_message: '', sample_job_id: 'j2', sample_execution_id: 'b', last_failed_at: at(60 * 20), over_time: [] }),
    errorGroup({ error_type: 'ValueError', count: 1, pipelines: ['crm'], sample_error_message: 'ValueError: no', sample_job_id: undefined, sample_execution_id: undefined, last_failed_at: at(5), over_time: [1] }),
  ]

  test('are by type, most jobs first, each with a run to open and when it struck', async ({ page, api, server }) => {
    api.db.day = { groups }
    api.db.executions = [run('a', 100, 90, { state: 'failed', jobs_completed: 7, jobs_failed: 3 })]
    await open(page, '/', server)
    const rows = errors(page).getByRole('row')
    await expect(rows).toHaveCount(4)
    await expect(rows.nth(1)).toHaveText('SourceErrorNo messagebilling, crm and 2 morelast Yesterday 16:001,200')
    await expect(rows.nth(2)).toHaveText("KeyError'id'orders_synclast 11:303")
    await expect(rows.nth(3)).toHaveText('ValueErrornocrmlast 11:551')
    // Without a sample there is nothing to open.
    await expect(rows.nth(3).getByRole('link')).toHaveCount(0)
    const parts = await rows.nth(2).locator('.error-when-bars i').evaluateAll((all) => all.map((i) => (i as HTMLElement).style.height))
    expect(parts).toEqual(['0px', '100%', '25%'])
    await expect(rows.nth(1).locator('.error-when-bars')).toHaveCount(0)
    await expect(errors(page)).toContainText('last 6 hours, all pipelines')

    const asked = api.sent('GET', /^\/stats\/errors$/).filter((c) => Date.parse(c.query.since) === NOW - 6 * HOUR)
    expect(asked[0].query).toEqual({ since: new Date(NOW - 6 * HOUR).toISOString(), parts: '24' })
    await rows.nth(2).getByRole('link').click()
    await expect(page).toHaveURL(/run=a&view=errors/)
    await expect(page.getByRole('dialog').getByRole('tab', { name: /^Errors/ })).toHaveAttribute('aria-selected', 'true')
  })

  test('bring their pipelines forward in the timeline while pointed at', async ({ page, api, server }) => {
    api.db.day = { groups }
    api.db.pipelines = [listedPipeline({ name: 'orders_sync', folder: 'sales' }), listedPipeline({ name: 'crm', folder: 'other' }), listedPipeline({ name: 'billing', folder: 'other' })]
    api.db.executions = [run('a', 100, 90), run('b', 100, 90, { pipeline_name: 'crm' }), run('c', 100, 90, { pipeline_name: 'billing' })]
    await open(page, '/', server)
    await expect(bar(page, 'b')).toBeVisible()
    await errors(page).getByText('ValueError').hover()
    await expect(row(page, 'orders_sync')).toHaveClass(/is-dim/)
    await expect(row(page, 'billing')).toHaveClass(/is-dim/)
    await expect(row(page, 'crm')).not.toHaveClass(/is-dim/)
    await expect(page.locator('[data-folder="sales"]')).toHaveClass(/is-dim/)
    await expect(page.locator('[data-folder="other"]')).not.toHaveClass(/is-dim/)
    await errors(page).getByRole('heading', { name: 'Errors' }).hover()
    await expect(row(page, 'orders_sync')).not.toHaveClass(/is-dim/)
  })

  test('are loading, then none, then not to be read', async ({ page, api, server }) => {
    api.db.day = { groups: [] }
    const release = server.hold('GET', /^\/stats\/errors$/)
    await open(page, '/', server)
    await expect(errors(page).getByLabel('Loading')).toBeVisible()
    release()
    await expect(errors(page)).toContainText('No job failed in this range.')
    // That is not known of the next range before it is read.
    const next = server.hold('GET', /^\/stats\/errors$/)
    await quick(page, 'Last 24 hours')
    await expect(errors(page).getByLabel('Loading')).toBeVisible()
    next()
    await expect(errors(page)).toContainText('No job failed in this range.')
    api.fail('GET', /^\/stats\/errors$/, 502, { detail: 'The manager is unavailable' })
    await quick(page, 'Last hour')
    await expect(errors(page)).toContainText('The errors could not be read')
    await expect(errors(page)).toContainText('The manager is unavailable')
    await expect(errors(page)).not.toContainText('No job failed')
  })

  test('lead to the shortest range of the Errors page that holds them', async ({ page, api, server }) => {
    api.db.history = history()
    const all = errors(page).getByRole('link', { name: 'All errors' })
    await open(page, '/', server)
    await expect(all).toHaveAttribute('href', '#/errors')
    await quick(page, 'Last 7 days')
    await expect(all).toHaveAttribute('href', '#/errors?range=7d')
    await quick(page, 'Last 30 days')
    await all.click()
    await expect(page).toHaveURL(/#\/errors\?range=30d$/)
  })

  test('lead to no range that the Errors page refuses', async ({ page, api, server }) => {
    const all = errors(page).getByRole('link', { name: 'All errors' })
    // The oldest hours kept: up to a minute over a day.
    await open(page, `/?from=${NOW - DAY - 30_000}&to=${NOW - 20 * HOUR}`, server)
    await expect(range(page)).toContainText('Yesterday')
    await expect(all).toHaveAttribute('href', '#/errors')
    api.db.history = history({ status: { ...history().status, max_range_days: 14 } })
    await page.goto('about:blank')
    await open(page, `/?from=${NOW - 10 * DAY}&to=${NOW - 9 * DAY}`, server)
    await expect(all).toHaveAttribute('href', '#/errors?range=7d')
  })

  test('stay, faded, while another range is read, and stay when they cannot be read again', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.day = { groups }
    await open(page, '/', server)
    await expect(errors(page).getByRole('row')).toHaveCount(4)
    const release = server.hold('GET', /^\/stats\/errors$/)
    await quick(page, 'Last hour')
    await expect(errors(page).locator('.errors-wrap')).toHaveAttribute('aria-busy', 'true')
    await expect(errors(page).getByRole('row')).toHaveCount(4)
    await pass(300)
    release()
    await expect(errors(page).locator('.errors-wrap')).toHaveAttribute('aria-busy', 'false')
    api.fail('GET', /^\/stats\/errors$/, 502, { detail: 'The manager is unavailable' })
    await pass(10_500)
    await expect(errors(page).getByRole('alert')).toHaveText('The errors could not be read again: The manager is unavailable')
    await expect(errors(page).getByRole('row')).toHaveCount(4)
  })

  test('are of the past hours asked about, once', async ({ page, api, server }) => {
    api.db.day = { groups }
    await open(page, `/?from=${NOW - 5 * HOUR}&to=${NOW - 4 * HOUR}`, server)
    await expect(errors(page).getByRole('row')).toHaveCount(4)
    await expect(errors(page)).toContainText('today 07:00 to 08:00, all pipelines')
    expect(api.sent('GET', /^\/stats\/errors$/).at(-1)!.query).toEqual({ since: new Date(NOW - 5 * HOUR).toISOString(), until: new Date(NOW - 4 * HOUR).toISOString(), parts: '24' })
  })

  test('are not asked about of hours that have not come', async ({ page, api, server }) => {
    api.db.day = { groups }
    await open(page, `/?from=${NOW + HOUR}&to=${NOW + 2 * HOUR}`, server)
    await expect(errors(page)).toContainText('No job failed in this range.')
    await expect(figure(page, 'Finished')).toHaveText('Finished0')
    await expect(figure(page, 'Succeeded')).toHaveText('Succeeded—')
    expect(api.sent('GET', /^\/stats\/(errors|timeline)$/).filter((c) => Date.parse(c.query.since) > NOW)).toHaveLength(0)
  })
})

test.describe('a run beside the page', () => {
  const failed = run('a', 200, 100, { state: 'failed', jobs_completed: 7, jobs_failed: 3, reason: 'Month end', triggered_by: 'dlq', error_message: '3 of 10 jobs failed; see /executions/a/errors' })
  const side = (page: Page, name = 'orders_sync') => page.getByRole('complementary', { name: `Run of ${name}` })

  test('says what it did and why it failed, and leads to the run and its errors', async ({ page, api, server }) => {
    api.db.pipelines = [structuredClone(PIPELINE)]
    api.db.executions = [failed, run('b', 60, 50, { pipeline_name: 'gone' })]
    api.db.errors.set('a', [errorGroup({ error_type: 'DestinationError', count: 3, sample_error_message: 'DestinationError: HTTP 503 Service Unavailable' })])
    await open(page, '/', server)
    await bar(page, 'a').click()
    await expect(side(page)).toBeVisible()
    await expect(bar(page, 'a')).toHaveAttribute('aria-pressed', 'true')
    await expect(side(page).getByRole('img')).toHaveAccessibleName('7 completed, 3 failed')
    for (const fact of ['Started08:40, dlq', 'Took1h 40m', 'Jobs10 of 10', 'Failed jobs3', 'Records out100', 'Reads and writesSqlSource → KafkaDestination', 'Foldersales/', 'ReasonMonth end', 'DestinationErrorHTTP 503 Service Unavailable'])
      await expect(side(page)).toContainText(fact)
    await expect(side(page).getByRole('link', { name: 'See errors' })).toHaveAttribute('href', '#/?run=a&view=errors')
    await side(page).getByRole('link', { name: 'Open run' }).click()
    await expect(page.getByRole('dialog').getByRole('tablist', { name: 'Execution details' })).toBeVisible()
    await page.goBack()
    await expect(page.getByRole('dialog')).toHaveCount(0)

    // Of a pipeline that is no longer there, what the run itself knows.
    await bar(page, 'b').click()
    await expect(side(page, 'gone')).toContainText('Jobs10 of 10')
    for (const not of ['Reads and writes', 'Folder', 'Reason', 'Failed jobs', 'See errors']) await expect(side(page, 'gone')).not.toContainText(not)
  })

  test('says what the run was refused with when its errors cannot be read', async ({ page, api, server }) => {
    api.fail('GET', /^\/executions\/a\/errors$/, 502)
    api.db.executions = [{ ...failed, error_message: 'SourceError: no such table' }]
    await open(page, '/', server)
    await bar(page, 'a').click()
    await expect(side(page)).toContainText('SourceError: no such table')
  })

  test('closes with its button, its bar and Escape, which gives the bar the focus back', async ({ page, api, server }) => {
    api.db.executions = [failed]
    await open(page, '/', server)
    await bar(page, 'a').click()
    await side(page).getByRole('button', { name: 'Close' }).click()
    await expect(side(page)).toHaveCount(0)
    await expect(bar(page, 'a')).toBeFocused()
    await page.keyboard.press('Enter')
    await expect(side(page)).toBeVisible()
    await bar(page, 'a').click()
    await expect(side(page)).toHaveCount(0)
    await bar(page, 'a').click()
    // Another key does nothing; Escape in an open menu closes that alone.
    await page.keyboard.press('a')
    await range(page).click()
    await expect(page.getByRole('dialog', { name: 'Time range' })).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(page.getByRole('dialog', { name: 'Time range' })).toBeHidden()
    await expect(side(page)).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(side(page)).toHaveCount(0)
    await expect(bar(page, 'a')).toBeFocused()
  })

  test('zooms the page to the run, and stays when the range moves off it', async ({ page, api, server }) => {
    api.db.executions = [failed]
    await open(page, '/', server)
    await bar(page, 'a').click()
    await side(page).getByRole('button', { name: 'Zoom to this run' }).click()
    // 15% of its 100 minutes on both sides.
    await expect(range(page)).toHaveText('Today 08:25 to 10:35')
    for (let i = 0; i < 3; i++) await button(page, 'Move forward in time').click()
    await expect(bar(page, 'a')).toHaveCount(0)
    await expect(side(page)).toContainText('Took1h 40m')
    await page.keyboard.press('Escape')
    await expect(side(page)).toHaveCount(0)
  })

  test('stays while the clock takes its run out of the range', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.executions = [run('s', 14, 13.5)]
    await open(page, '/?last=900000', server)
    await bar(page, 's').click()
    await expect(side(page)).toContainText('Took30s')
    await pass(3 * MIN)
    await expect(bar(page, 's')).toHaveCount(0)
    await expect(side(page)).toContainText('Took30s')
  })

  test('stays as it was once its run is nowhere to be read any more', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.executions = [run('gone', 100, 90)]
    await open(page, '/', server)
    await bar(page, 'gone').click()
    await expect(side(page)).toContainText('Took10m 00s')
    // Purged by the manager, with no history that has it.
    api.db.executions = []
    await pass(3100)
    await pass(500)
    await expect(bar(page, 'gone')).toHaveCount(0)
    await expect(side(page)).toContainText('Took10m 00s')
  })

  test('is followed as the run goes on, and says when it will be done', async ({ page, api, server }) => {
    const going = run('g', 20, null, { total_jobs: 100, jobs_completed: 40 })
    api.db.executions = [going]
    api.db.stats.set('g', stats(going, { jobs_per_minute: [...Array<number>(25).fill(0), 2, 2, 2, 2, 2] }))
    await open(page, '/', server)
    await bar(page, 'g').click()
    await expect(side(page)).toContainText('Running for20m 00s')
    await expect(side(page)).toContainText('Jobs40 of 100')
    await expect(side(page)).toContainText('Done at about12:30')
    await expect.poll(() => api.streams!.length).toBeGreaterThan(0)
    api.db.executions = [{ ...going, state: 'completed', jobs_completed: 100, completed_at: at(0) }]
    api.db.stats.delete('g')
    api.streams!.findLast((s) => s.open)!.send('executions', api.db.executions)
    await expect(side(page)).toContainText('Completed')
    await expect(side(page)).toContainText('Jobs100 of 100')
    await expect(side(page)).not.toContainText('Done at about')
  })

  test('is not asked about in a hidden tab, and a failed read leaves what was known', async ({ page, api, server }) => {
    const going = run('g', 20, null, { total_jobs: 100, jobs_completed: 40 })
    api.db.executions = [going]
    await open(page, '/', server)
    const read = () => api.sent('GET', /^\/executions\/g\/stats$/).length
    await bar(page, 'g').click()
    await expect(side(page)).toContainText('Jobs40 of 100')
    const heal = api.fail('GET', /^\/executions\/g\/stats$/, 503)
    let before = read()
    await expect.poll(read, { timeout: 15_000 }).toBeGreaterThan(before)
    await expect(side(page)).toContainText('Jobs40 of 100')
    heal()
    await page.evaluate(() => {
      Object.defineProperty(document, 'hidden', { configurable: true, get: () => true })
      document.dispatchEvent(new Event('visibilitychange'))
    })
    before = read()
    // Real time: the page's clock stands still here, its timers do not.
    await page.evaluate(() => new Promise((done) => setTimeout(done, 11_000)))
    expect(read()).toBe(before)
  })

  test('that came back after a pause is timed from then, and not at all while nothing finishes', async ({ page, api, server }) => {
    const back = run('back', 300, null, { total_jobs: 1000, jobs_completed: 60 })
    const stuck = run('stuck', 300, null, { total_jobs: 1000, jobs_completed: 60, pipeline_name: 'stuck' })
    api.db.executions = [back, stuck]
    api.db.stats.set('back', stats(back, { jobs_per_minute: [...Array<number>(28).fill(0), 20, 20] }))
    api.db.stats.set('stuck', stats(stuck, { jobs_per_minute: Array<number>(30).fill(0) }))
    await open(page, '/', server)
    await bar(page, 'back').click()
    await expect(side(page)).toContainText('Done at about12:47')
    await bar(page, 'stuck').click()
    await expect(side(page, 'stuck')).toContainText('Running for5h 00m')
    await expect(side(page, 'stuck')).not.toContainText('Done at about')
  })
})

test.describe('the runs of the range', () => {
  const many = (n: number, first: number, every: number) => Array.from({ length: n }, (_, i) => run(`r${String(i).padStart(4, '0')}`, first + i * every, first + i * every - every / 2, { jobs_completed: 1, total_jobs: 1 }))
  const completed = (page: Page) => page.getByRole('group', { name: 'Show runs by state' }).getByRole('button', { name: /^Completed/ })

  test('are read page by page, and only what a range beyond them needs', async ({ page, api, server }) => {
    api.db.executions = many(450, 10, 1)
    const release = server.hold('GET', /^\/executions$/)
    await open(page, '/', server)
    release()
    await expect(completed(page)).toHaveText('Completed 351')
    const paged = () => api.sent('GET', /^\/executions$/).filter((c) => c.query.active_since)
    expect(paged().map((c) => c.query.before).filter(Boolean)).toEqual(['r0199', 'r0399'])
    const before = paged().length
    // Inside what was read: nothing to ask.
    await button(page, 'Zoom in').click()
    await expect(completed(page)).toHaveText('Completed 171')
    await button(page, 'Move back in time').click()
    await expect(completed(page)).not.toHaveText('Completed 171')
    expect(paged()).toHaveLength(before)
    await range(page).click()
    await button(page, 'Last 24 hours').click()
    await expect(completed(page)).toHaveText('Completed 450')
    await expect.poll(() => paged().length).toBeGreaterThan(before)
  })

  test('say while older ones are read, and how far back they go when there are too many', async ({ page, api, server }) => {
    api.db.executions = many(2300, 1, 0.5)
    await open(page, '/', server)
    await expect(timeline(page)).toContainText('7 hours in view')
    await expect(completed(page)).toHaveText('Completed 719')
    const release = server.hold('GET', /^\/executions$/)
    await quick(page, 'Last 24 hours')
    await expect(timeline(page)).toContainText('reading older runs…')
    release()
    await expect(timeline(page)).toContainText('2,000 runs · 1.2 days in view · runs back to Yesterday 19:19, zoom in for older ones')
  })

  test('are read again after a failed read, with a word about it meanwhile', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.executions = many(250, 30, 3)
    // The list itself is read; the older pages are not.
    const answer = api.answer
    let down = true
    api.answer = (input, init) => (down && String(input).includes('active_since') ? Promise.resolve(new Response('{"detail":"The manager is unavailable"}', { status: 502, headers: { 'content-type': 'application/json' } })) : answer(input, init))
    await open(page, '/', server)
    await expect(completed(page)).toBeVisible()
    // Off the round hours, at which the range would be read anew anyway.
    await pass(10 * MIN)
    await quick(page, 'Last 24 hours')
    await pass(300)
    await expect(timeline(page)).toContainText('older runs could not be read: The manager is unavailable')
    await expect(completed(page)).toHaveText('Completed 200')
    down = false
    await pass(10_500)
    await pass(300)
    await expect(timeline(page)).not.toContainText('older runs could not be read')
    await expect(completed(page)).toHaveText('Completed 250')
  })

  test('of a range that was left while it was read, or could not be, are not mixed into the next', async ({ page, api, server }) => {
    api.db.executions = many(250, 30, 3)
    const answer = api.answer
    let refused = false
    api.answer = (input, init) => (refused && String(input).includes('active_since') ? Promise.resolve(new Response('{"detail":"The manager is unavailable"}', { status: 502, headers: { 'content-type': 'application/json' } })) : answer(input, init))
    const since = (url: string) => Date.parse(new URL(url).searchParams.get('active_since') ?? '')
    const first = page.waitForResponse((r) => since(r.url()) > NOW - 23 * HOUR)
    await open(page, '/', server)
    await (await first).finished()
    await expect(completed(page)).toHaveText('Completed 111')
    for (const fails of [false, true]) {
      refused = fails
      const release = server.hold('GET', /^\/executions$/)
      const asked = page.waitForRequest((r) => since(r.url()) < NOW - 23 * HOUR)
      await quick(page, 'Last 24 hours')
      const request = await asked
      await quick(page, 'Last 15 minutes')
      release()
      expect((await request.response())!.status()).toBe(fails ? 502 : 200)
      await expect(completed(page)).toHaveText('Completed 0')
      await expect(timeline(page)).not.toContainText('could not be read')
    }
    refused = false
    await quick(page, 'Last 24 hours')
    await expect(completed(page)).toHaveText('Completed 250')
  })

  test('stand when the page is left for a moment, and only what changed since is asked for', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.executions = [run('open', 30, null), run('ended', 60, 50), run('early', 340, 330)]
    const asked = () => api.sent('GET', /^\/executions$/).filter((c) => c.query.active_since).map((c) => Date.parse(c.query.active_since))
    /** Until one more read of the range is done: it waits for the range to stand still, by the page's clock. */
    const read = async (more: number) => {
      await expect.poll(async () => (await pass(300), asked().length)).toBeGreaterThanOrEqual(more)
      await expect(timeline(page)).not.toContainText('reading older runs')
    }
    await open(page, '/', server)
    await read(1)
    await expect(completed(page)).toHaveText('Completed 2')
    const link = (name: string) => page.getByRole('navigation').getByRole('link', { name })
    await link('Pipelines').click()
    await expect(page.getByRole('heading', { level: 1, name: 'Pipelines' })).toBeVisible()
    await pass(2 * MIN)
    // One ended and one began while another page was open.
    api.db.executions = [run('new', -1, null), run('open', 30, -1), run('ended', 60, 50), run('early', 340, 330)]
    const before = asked().length
    await link('Overview').click()
    await read(before + 1)
    await expect(completed(page)).toHaveText('Completed 3')
    for (const id of ['new', 'open', 'ended', 'early']) await expect(bar(page, id)).toBeVisible()
    expect(Math.min(...asked().slice(before))).toBeGreaterThan(NOW - 5 * MIN)
    // A range that the read before does not reach is read whole.
    const more = asked().length + 1
    await quick(page, 'Last 24 hours')
    await read(more)
    expect(Math.min(...asked())).toBeLessThan(NOW - 23 * HOUR)
  })

  test('that Postgres purged are read once more, as they ended', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.history = history()
    api.db.executions = [run('brief', 3 * 24 * 60, null, { jobs_completed: 3 })]
    await open(page, `/?from=${NOW - 4 * DAY}&to=${NOW + HOUR}`, server)
    const running = page.getByRole('group', { name: 'Show runs by state' }).getByRole('button', { name: /^Running/ })
    await expect(running).toHaveText('Running 1')
    await pass(500)
    await expect.poll(() => api.sent('GET', /^\/analytics\/executions$/).length).toBeGreaterThan(0)
    await expect(timeline(page)).not.toContainText('reading older runs')
    api.db.executions = []
    api.db.purged = [run('brief', 3 * 24 * 60, 1)]
    await pass(3100)
    await expect(running).toHaveText('Running 0')
    await pass(500)
    await expect(completed(page)).toHaveText('Completed 1')
  })
})

test.describe('with history', () => {
  const hour = (n: number) => new Date(Math.floor((NOW - n * HOUR) / HOUR) * HOUR).toISOString()
  const overview = {
    ...history().overview,
    jobs: 1200,
    jobs_by_outcome: { completed: 1170, failed: 30 },
    failures: 30,
    records_out: 45_000,
    hourly: [
      { hour: hour(75), jobs: { completed: 100, deduplicated: 0, failed: 0, cancelled: 0 }, records_out: 1 },
      { hour: hour(50), jobs: { completed: 1000, deduplicated: 70, failed: 30, cancelled: 500 }, records_out: 44_999 },
    ],
  }
  const week = () =>
    history({
      overview,
      pipelines: [pipelineHistory('orders_sync', { jobs: 1000, failures: 30, records_out: 1 }), pipelineHistory('enrich_users', { jobs: 200 })],
      errors: {
        orders_sync: [
          // Only attempts that were retried met it: no job failed with it.
          errorHistory({ error_type: 'TimeoutError', failures: 90, failed_jobs: 0, sample_execution_id: null, sample_job_id: null }),
          errorHistory({ error_type: 'SourceError', failed_jobs: 30, sample_message: null, sample_execution_id: 'p1', sample_job_id: 'j1' }),
        ],
      },
    })

  test('counts days in ClickHouse, against as many days before', async ({ page, api, server }) => {
    api.db.history = week()
    api.db.purged = [run('p1', 50 * 60, 49 * 60), run('p2', 90 * 60, 80 * 60, { pipeline_name: 'enrich_users' })]
    await open(page, '/?last=604800000', server)
    await expect(figure(page, 'Finished')).toHaveText('Finished1,200same as the 7 days before')
    await expect(figure(page, 'Failed')).toHaveText('Failed30was 30')
    await expect(row(page, 'orders_sync').locator('.rt-end')).toHaveText('3097%')
    await expect(row(page, 'enrich_users').locator('.rt-end')).toHaveText('100%')
    await expect(bar(page, 'p1')).toBeVisible()
    const [now, before] = api.sent('GET', /^\/analytics\/overview$/).map((c) => c.query)
    expect([now, before].map((q) => [Date.parse(q.from), Date.parse(q.to)]).toSorted((a, b) => b[0] - a[0])).toEqual([
      [NOW - 7 * DAY, NOW],
      [NOW - 14 * DAY, NOW - 7 * DAY],
    ])
    await expect(errors(page).getByRole('row')).toHaveCount(2)
    await expect(errors(page).getByRole('row').nth(1)).toHaveText(/^SourceErrorOpen the runorders_sync/)
    await expect(errors(page).getByRole('link', { name: 'Open the run' })).toHaveAttribute('href', '#/?last=604800000&run=p1&view=errors')
    expect(api.sent('GET', /^\/analytics\/errors$/).at(-1)!.query).toEqual({ from: new Date(NOW - 7 * DAY).toISOString() })
  })

  test('has bars of whole days over a month where there is little room, and nothing older to compare with', async ({ page, api, server }) => {
    await page.setViewportSize({ width: 1024, height: 720 })
    api.db.history = week()
    await open(page, '/?last=2592000000', server)
    await expect(figure(page, 'Finished')).toHaveText('Finished1,200')
    await expect(jobs(page)).toContainText('per day')
    const days = jobs(page).locator('.jobs-bar')
    await expect(days.first()).toBeVisible()
    await days.last().hover()
    await expect(tip(page)).toHaveText(/^1[45] Dec 00:00 – (1[56] Dec|Yesterday) 00:00Jobs finished1,[12]00Failed30$/)
    expect(api.sent('GET', /^\/analytics\/overview$/)).toHaveLength(1)
  })

  test('asks for the older days that were picked, to their end', async ({ page, api, server }) => {
    api.db.history = week()
    api.db.purged = [run('p1', 72 * 60, 71 * 60)]
    const [from, to] = [NOW - 4 * DAY, NOW - 2 * DAY]
    await open(page, `/?from=${from}&to=${to}`, server)
    await expect(figure(page, 'Finished')).toHaveText('Finished1,200same as the 2 days before')
    await expect(bar(page, 'p1')).toBeVisible()
    await expect(errors(page)).toContainText('SourceError')
    const picked = { from: new Date(from).toISOString(), to: new Date(to).toISOString() }
    expect(api.sent('GET', /^\/analytics\/errors$/).at(-1)!.query).toEqual(picked)
    expect(api.sent('GET', /^\/analytics\/overview$/).map((c) => c.query)).toContainEqual(picked)
  })

  test('counts a few hours of an older day, by the hour, and no runs of its own', async ({ page, api, server }) => {
    api.db.history = history({ overview: { ...overview, hourly: [{ hour: hour(30), jobs: { completed: 1170, failed: 30 }, records_out: 1 }] } })
    // Ten jobs of its own, which the page would add up.
    api.db.purged = [run('p1', 30 * 60, 29 * 60)]
    const picked = { from: new Date(NOW - 30 * HOUR).toISOString(), to: new Date(NOW - 27 * HOUR).toISOString() }
    await open(page, `/?from=${NOW - 30 * HOUR}&to=${NOW - 27 * HOUR}`, server)
    await expect(bar(page, 'p1')).toBeVisible()
    await expect(figure(page, 'Finished')).toHaveText('Finished1,200same as the 3 hours before')
    await expect(jobs(page)).toContainText('peak 1,200 per hour')
    expect(api.sent('GET', /^\/analytics\/overview$/).map((c) => c.query)).toContainEqual(picked)
    expect(api.sent('GET', /^\/analytics\/errors$/).at(-1)!.query).toEqual(picked)
    expect(api.sent('GET', /^\/stats\/timeline$/)).toHaveLength(0)
  })

  test('is waited for before days are shown: neither their number nor another range stands in', async ({ page, api, server }) => {
    api.db.history = week()
    api.db.executions = [run('here', 100, 90)]
    api.db.timeline = counted({ total: counts(5, 0) })
    const release = server.hold('GET', /^\/analytics\/status$/)
    await open(page, '/?last=604800000', server)
    await expect(bar(page, 'here')).toBeVisible()
    await page.waitForTimeout(600)
    await expect(range(page)).toHaveText('Last 7 days')
    await expect(figure(page, 'Finished')).toHaveText('Finished')
    await range(page).click()
    await expect(page.getByRole('dialog', { name: 'Time range' })).toContainText('How far back the history goes is still being read.')
    await page.keyboard.press('Escape')
    release()
    await expect(figure(page, 'Finished')).toHaveText('Finished1,200same as the 7 days before')
    await expect(range(page)).toHaveText('Last 7 days')
    expect(api.sent('GET', /^\/stats\/timeline$/)).toHaveLength(0)
  })

  test('is not waited for by hours that Postgres holds', async ({ page, api, server }) => {
    api.db.timeline = counted({ total: counts(5, 0) })
    const release = server.hold('GET', /^\/analytics\/status$/)
    await open(page, '/', server)
    await expect(figure(page, 'Finished')).toHaveText('Finished5')
    release()
  })

  test('has the jobs and the errors of a day, each read again as often as those of an hour', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.history = week()
    const asked = () => [/^\/analytics\/overview$/, /^\/analytics\/errors$/].map((route) => api.sent('GET', route).filter((c) => Date.parse(c.query.from) > NOW - DAY - MIN).length)
    await open(page, '/?last=86400000', server)
    await expect(figure(page, 'Failed')).toHaveText('Failed30was 30')
    await expect(errors(page)).toContainText('SourceError')
    expect(asked()).toEqual([1, 1])
    await pass(10_500)
    await expect.poll(asked).toEqual([2, 2])
    expect(api.sent('GET', /^\/stats\/(timeline|errors)$/).filter((c) => c.query.step || c.query.parts)).toHaveLength(0)
  })

  test('has its last day from Postgres, jobs and errors together, while ClickHouse is away', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.history = week()
    api.db.timeline = counted({ total: counts(995, 5) })
    api.db.day = { groups: [errorGroup({ error_type: 'KeyError', count: 5 })] }
    api.db.executions = [run('here', 100, 90)]
    // Only one of the reads fails: the other does not stay with the history.
    const heal = api.fail('GET', /^\/analytics\/errors$/, 503, { detail: 'ClickHouse did not answer' })
    await open(page, '/?last=86400000', server)
    await pass(300)
    await expect(figure(page, 'Failed')).toHaveText('Failed5')
    await expect(errors(page).getByRole('row')).toHaveCount(2)
    await expect(errors(page)).toContainText('KeyError')
    const note = page.getByText('The run history (ClickHouse) does not answer. This range shows what Postgres still holds.')
    await expect(note).toBeVisible()
    await pass(300)
    await expect(timeline(page)).not.toContainText('could not be read')

    // A longer range is not whole there, and says that it could not be read.
    await quick(page, 'Last 7 days')
    await pass(300)
    await expect(errors(page)).toContainText('The errors could not be read')
    await expect(note).toHaveCount(0)
    await quick(page, 'Last 24 hours')
    await pass(300)
    await expect(note).toBeVisible()

    heal()
    await pass(15_500)
    await expect(note).toHaveCount(0)
    await pass(300)
    await expect(figure(page, 'Failed')).toHaveText('Failed30was 30')
    await expect(errors(page)).toContainText('SourceError')
  })

  test('has the runs of a few hours from Postgres too while ClickHouse is away, and goes back where it keeps one day', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.history = history({ status: { ...history().status, max_range_days: 1 } })
    // More than the page that is in hand, each under way in the range.
    api.db.executions = Array.from({ length: 250 }, (_, i) => run(`r${i}`, 20 + i, 19 + i))
    const heal = api.fail('GET', /^\/analytics\/executions$/, 503, { detail: 'ClickHouse did not answer' })
    await open(page, '/', server)
    await pass(300)
    const note = page.getByText('The run history (ClickHouse) does not answer. This range shows what Postgres still holds.')
    await expect(note).toBeVisible()
    await pass(300)
    await expect(timeline(page)).toContainText('250 runs')
    await expect(timeline(page)).not.toContainText('could not be read')

    // Jobs and errors can be read, the runs still cannot: nothing moves back.
    await pass(15_500)
    await expect.poll(() => api.sent('GET', /^\/analytics\/errors$/).length).toBeGreaterThan(0)
    await expect(note).toBeVisible()
    heal()
    await pass(15_500)
    await expect(note).toHaveCount(0)
    await pass(300)
    await expect(timeline(page)).toContainText('250 runs')
    await expect(timeline(page)).not.toContainText('could not be read')
  })

  test('says what of it cannot be read when ClickHouse does not answer, and shows what is in hand', async ({ page, api, server }) => {
    api.db.history = week()
    api.db.executions = [run('here', 100, 90)]
    for (const route of [/^\/analytics\/executions$/, /^\/analytics\/errors$/, /^\/analytics\/overview$/]) api.fail('GET', route, 503, { detail: 'ClickHouse did not answer' })
    await open(page, '/?last=604800000', server)
    await expect(timeline(page)).toContainText('older runs could not be read: ClickHouse did not answer')
    await expect(errors(page)).toContainText('The errors could not be read')
    await expect(errors(page)).toContainText('ClickHouse did not answer')
    await expect(page.getByRole('group', { name: 'Show runs by state' })).toContainText('Completed 1')
    await expect(jobs(page).getByRole('alert')).toHaveText('The jobs of this range could not be read: ClickHouse did not answer')
    await expect(figure(page, 'Finished')).toHaveText('Finished—')
  })
})

test.describe('hours of the history, half an hour off those of the reader', () => {
  test.use({ timezoneId: 'Asia/Kolkata' })
  const utc = (time: string) => Date.parse(`2026-12-16T${time}Z`)
  const hours = (...all: [string, number][]) =>
    history({ overview: { ...history().overview, jobs: 286, jobs_by_outcome: { completed: 286 }, failures: 0, hourly: all.map(([time, completed]) => ({ hour: new Date(utc(time)).toISOString(), jobs: { completed }, records_out: 1 })) } })

  for (const [what, hour, from, to, shown] of [
    ['minutes', '01:00', '01:36', '01:56', '06:30 – 07:30'],
    // Wide bars are put together from hours, which they must not cut.
    ['days', '02:00', '02:40', '', '06:30 – 08:30'],
  ] as const)
    test(`are all drawn, each where it was, over ${what}`, async ({ page, api, server }) => {
      api.db.history = hours([hour, 286])
      await open(page, `/?from=${utc(from)}&to=${to ? utc(to) : utc(from) + 5 * DAY}`, server)
      await expect(figure(page, 'Finished')).toContainText('Finished286')
      await expect(jobs(page)).toContainText('peak 286 per')
      const bars = jobs(page).locator('.jobs-bar')
      await expect(bars).toHaveCount(1)
      await bars.hover()
      await expect(tip(page)).toContainText(`${shown}Jobs finished286`)
    })
})

test.describe('the last run of every pipeline', () => {
  const cell = (page: Page, pipeline: string) => page.getByRole('row').filter({ has: page.getByRole('link', { name: pipeline, exact: true }) }).getByRole('cell').nth(2)
  const names = (api: FakeApi, ...all: string[]) => (api.db.pipelines = all.map((name) => listedPipeline({ name })))

  test('is the newest Postgres holds, however many of another pipeline are newer', async ({ page, api, server }) => {
    names(api, 'busy', 'daily', 'two', 'idle')
    api.db.executions = [...Array.from({ length: 230 }, (_, i) => run(`b${i}`, 1 + i / 10, 1 + i / 10 - 0.05, { pipeline_name: 'busy' })), run('d', 600, 590, { pipeline_name: 'daily', state: 'failed', jobs_completed: 8, jobs_failed: 2 }),
      run('t1', 2, null, { pipeline_name: 'two' }),
      run('t2', 1.5, 1.4, { pipeline_name: 'two' }),
    ]
    await openPipelines(page, server)
    await expect(cell(page, 'daily')).toHaveText('Failed10 h ago2 jobs failed')
    await expect(cell(page, 'two')).toHaveText('Completed2 min ago1 older run open')
    await expect(cell(page, 'busy')).toHaveText('Completed1 min ago')
    await expect(cell(page, 'idle')).toHaveText('Never run')
    expect(api.sent('GET', /^\/executions$/).some((c) => c.query.latest === 'true')).toBe(true)
  })

  test('is what the history or a schedule remembers once Postgres has purged it', async ({ page, api, server }) => {
    names(api, 'open_one', 'newer_there', 'newer_here', 'by_schedule', 'by_both', 'idle')
    api.db.executions = [run('o', 5 * 24 * 60, null, { pipeline_name: 'open_one' }), run('t', 6000, 5990, { pipeline_name: 'newer_there', state: 'failed', jobs_failed: 1 }), run('h', 60, 50, { pipeline_name: 'newer_here' })]
    api.db.history = history({
      pipelines: [
        pipelineHistory('open_one', { last_run_at: `${at(100)}Z`, last_state: 'completed' }),
        pipelineHistory('newer_there', { last_run_at: `${at(2 * 24 * 60)}Z`, last_state: 'completed' }),
        pipelineHistory('newer_here', { last_run_at: `${at(3000)}Z`, last_state: 'failed' }),
        pipelineHistory('by_both', { last_run_at: `${at(3 * 24 * 60)}Z`, last_state: 'failed' }),
      ],
    })
    const last = { ...SCHEDULE, runtime_params: {}, upcoming_runs: [] }
    api.db.schedules = [
      { ...last, pipeline_name: 'by_schedule', last_triggered_at: at(40 * 24 * 60), last_execution_id: 's1', last_execution_state: 'completed' },
      { ...last, pipeline_name: 'by_both', last_triggered_at: at(24 * 60), last_execution_id: 's2', last_execution_state: null },
      { ...last, pipeline_name: 'newer_here', last_triggered_at: at(5000), last_execution_id: 's3', last_execution_state: 'failed' },
      { ...last, pipeline_name: 'idle', last_triggered_at: null },
    ]
    await openPipelines(page, server)
    await expect(cell(page, 'newer_there')).toHaveText('Completed2 d ago')
    await expect(cell(page, 'newer_here')).toHaveText('Completed1 h ago')
    await expect(cell(page, 'open_one')).toHaveText('Running5 d ago')
    await expect(cell(page, 'by_schedule')).toHaveText('Completed40 d ago')
    await expect(cell(page, 'by_both')).toHaveText('1 d ago')
    await expect(cell(page, 'idle')).toHaveText('No run in 30 days')
  })

  test('is not said to be none while it cannot be read, and is once it can', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    names(api, 'daily', 'idle')
    api.db.history = history({ pipelines: [] })
    api.db.history.status.max_range_days = 1
    const answer = api.answer
    let down = true
    api.answer = (input, init) => (down && String(input).includes('latest=true') ? Promise.resolve(new Response('{"detail":"The manager is unavailable"}', { status: 502, headers: { 'content-type': 'application/json' } })) : answer(input, init))
    await openPipelines(page, server)
    await expect(page.getByRole('alert')).toHaveText('Some last runs could not be read: The manager is unavailable')
    await expect(cell(page, 'idle')).toHaveText('Not read')
    down = false
    api.db.executions = [run('d', 60, 50, { pipeline_name: 'daily' })]
    await pass(15_500)
    await expect(cell(page, 'daily')).toContainText('Completed')
    await expect(cell(page, 'idle')).toHaveText('No run in a day')
    await expect(page.getByRole('alert')).toHaveCount(0)
  })
  test('is asked for again from Postgres and the history, and no more once the page is left', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    names(api, 'daily')
    api.db.history = history({ pipelines: [] })
    const heal = api.fail('GET', /^\/analytics\/pipelines$/, 503, { detail: 'ClickHouse did not answer' })
    await openPipelines(page, server)
    await expect(page.getByRole('alert').filter({ hasText: 'Some last runs' })).toHaveText('Some last runs could not be read: ClickHouse did not answer')
    await expect(cell(page, 'daily')).toHaveText('Not read')
    heal()
    api.db.history.pipelines = [pipelineHistory('daily', { last_run_at: `${at(3 * 24 * 60)}Z`, last_state: 'completed' })]
    await pass(15_500)
    await expect(cell(page, 'daily')).toHaveText('Completed3 d ago')
    const latest = () => api.sent('GET', /^\/executions$/).filter((c) => c.query.latest === 'true').length
    await expect.poll(latest).toBeGreaterThan(1)
    await page.getByRole('link', { name: 'DLQ', exact: true }).click()
    await titled(page, 'DLQ')
    const n = latest()
    await pass(16_000)
    await pass(16_000)
    expect(latest()).toBe(n)
  })
})
