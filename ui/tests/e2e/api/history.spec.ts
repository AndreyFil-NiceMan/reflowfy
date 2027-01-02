// What the console reads from the run history (/analytics/*) beside a run's own panel: the error
// types of a range and a pipeline's performance; and the times and counts that every page writes.
import type { Page } from '@playwright/test'
import type * as A from '../../../src/api/schema'
import { errorHistory, execution, history, historyStatus, pipelineHistory, SCHEDULE, stats, type FakeApi } from '../../fake/api'
import { expect, open, pick, stopClocks, test } from '../fixtures'

test.use({ timezoneId: 'UTC' })

const NOW = Date.parse('2026-12-17T12:30:00Z')
const HOUR = 3_600_000
const DAY = 24 * HOUR
const at = (ms: number) => new Date(NOW + ms).toISOString()
const now = (page: Page, api: FakeApi) => stopClocks(page, api, NOW)

const ranges = (page: Page) => page.getByRole('group', { name: 'Time range' })
const range = (page: Page, name: string) => ranges(page).getByRole('button', { name, exact: true })
/** What the console last asked of a route. */
const asked = (api: FakeApi, route: RegExp) => api.sent('GET', route).at(-1)?.query

test.describe('the Errors page', () => {
  const types = (page: Page) => page.getByRole('region', { name: 'Error types' })
  const rows = (page: Page) => types(page).locator('tbody').getByRole('row')

  test('lists each type once across pipelines, the one with most failed jobs first', async ({ page, api, server }) => {
    await now(page, api)
    const seen = { first_seen: at(-5 * HOUR), last_seen: at(-30 * 60_000) }
    api.db.history = history({
      errors: {
        orders_sync: [errorHistory({ ...seen, failures: 9, failed_jobs: 4, runs: 2 }), errorHistory({ ...seen, error_type: 'TimeoutError', failures: 8, failed_jobs: 1, runs: 1, sample_message: null, sample_job_id: '' })],
        enrich_users: [errorHistory({ ...seen, failures: 2, failed_jobs: 2, runs: 1 }), errorHistory({ ...seen, error_type: 'KeyError', failures: 1, failed_jobs: 1, runs: 1, sample_message: "KeyError: 'id'" })],
      },
    })
    await open(page, '/errors', server)
    await expect(types(page)).toContainText('3 types · 8 failed jobs')
    // As many failed jobs: the one that failed more often is first.
    await expect(rows(page).locator('.error-type')).toHaveText(['DestinationError', 'TimeoutError', 'KeyError'])
    const first = rows(page).nth(0)
    await expect(first.getByRole('cell').nth(1)).toHaveText('6')
    await expect(first.getByRole('cell').nth(2)).toHaveText('11')
    await expect(first.getByRole('link', { name: 'orders_sync' })).toBeVisible()
    await expect(first.getByRole('link', { name: 'enrich_users' })).toBeVisible()
    await expect(first).toContainText('last 30 min ago')
    await expect(first).toContainText('first 5 h ago · 3 runs')
    await expect(rows(page).nth(1)).toContainText('· 1 run')
    // A type that is a bug fails the same way every time.
    await expect(rows(page).nth(2)).toContainText('never retried')
    await expect(first).not.toContainText('never retried')
    // The history kept no job of it to open.
    await expect(rows(page).nth(1).getByRole('link', { name: /Open a failing job/ })).toHaveCount(0)
    expect(asked(api, /^\/analytics\/errors$/)).toEqual({ from: at(-DAY), parts: '24' })
  })

  test('a longer range is read from the history by the day, and one pipeline by its own route', async ({ page, api, server }) => {
    await now(page, api)
    api.db.history = history()
    await open(page, '/errors', server)
    await expect(types(page).getByRole('columnheader', { name: 'Per hour' })).toBeVisible()
    await range(page, '7 days').click()
    await expect(types(page).getByRole('columnheader', { name: 'Per day' })).toBeVisible()
    await expect(page).toHaveURL(/range=7d/)
    expect(asked(api, /^\/analytics\/errors$/)).toEqual({ from: at(-7 * DAY), parts: '7' })

    await pick(page, page.getByRole('combobox', { name: 'Pipeline' }), 'enrich_users')
    await expect(types(page)).toContainText('2 types · 3 failed jobs')
    expect(asked(api, /^\/analytics\/pipelines\/enrich_users\/errors$/)).toEqual({ from: at(-7 * DAY), parts: '7' })

    // All the days it keeps, less a minute: a range is refused once it is any longer.
    await range(page, '30 days').click()
    await expect.poll(() => asked(api, /^\/analytics\/pipelines\/enrich_users\/errors$/)).toEqual({ from: at(-30 * DAY + 60_000), parts: '30' })
    await expect(types(page)).toContainText('2 types · 3 failed jobs')

    await range(page, '24 h').click()
    await expect(page).not.toHaveURL(/range=/)
  })

  test('a range longer than the history kept cannot be asked for, nor opened by its address', async ({ page, api, server }) => {
    await now(page, api)
    api.db.history = history({ status: historyStatus({ retention_days: 7, max_range_days: 7 }) })
    await open(page, '/errors?range=30d', server)
    await expect(range(page, '30 days')).toBeDisabled()
    await expect(range(page, '30 days')).toHaveAttribute('title', 'This deployment keeps 7 days of history')
    await expect(range(page, '24 h')).toHaveAttribute('aria-pressed', 'true')
    await expect(types(page)).toContainText('2 types')
    await expect(range(page, '7 days')).toBeEnabled()
  })

  test('says when the history cannot be read, and shows it when it can', async ({ page, api, server }) => {
    await page.clock.install()
    api.db.history = history()
    const back = api.fail('GET', /^\/analytics\/errors$/, 503, { detail: 'ClickHouse did not answer' })
    await open(page, '/errors', server)
    await page.clock.runFor(1000)
    await expect(types(page)).toContainText('The history could not be read')
    await expect(types(page)).toContainText('ClickHouse did not answer')
    back()
    await page.clock.runFor(15_000)
    await expect(rows(page)).toHaveCount(2)

    // The rows stay beside the word that they are of before.
    api.fail('GET', /^\/analytics\/errors$/, 503, { detail: 'ClickHouse did not answer' })
    await page.clock.runFor(15_000)
    await expect(types(page).getByRole('alert')).toHaveText('The history could not be read again: ClickHouse did not answer')
    await expect(rows(page)).toHaveCount(2)
  })

  test('without a history it lists the failed jobs Postgres holds of the last day', async ({ page, api, server }) => {
    const group = (over: Partial<A.ErrorGroup>): A.ErrorGroup => ({
      error_type: 'DestinationError', count: 3, executions: 2, pipelines: ['orders_sync'], first_failed_at: at(-2 * HOUR), last_failed_at: at(-HOUR),
      sample_job_id: 'j-1', sample_execution_id: 'e-done-0002', sample_error_message: 'DestinationError: HTTP 503', ...over,
    })
    await now(page, api)
    api.db.day = {
      groups: [
        group({ over_time: [...Array<number>(23).fill(0), 3] }),
        // An older worker's job: no type of its own, so its message tells it.
        group({ error_type: null, count: 1, executions: 1, pipelines: ['enrich_users'], sample_execution_id: null, sample_error_message: "KeyError: 'id'" }),
        group({ error_type: 'OSError', count: 1, first_failed_at: null, last_failed_at: null, sample_error_message: null }),
      ],
    }
    await open(page, '/errors', server)
    await expect(page.getByText('Showing the last 24 hours, which is what Postgres still holds.')).toBeVisible()
    await expect(rows(page).locator('.error-type')).toHaveText(['DestinationError', 'KeyError', 'OSError'])
    await expect(rows(page).nth(2)).toContainText('No message')
    await expect(rows(page).nth(2)).toContainText('last —')
    await expect(rows(page).nth(0)).toContainText('HTTP 503')
    await expect(rows(page).nth(0).getByRole('cell').nth(1)).toHaveText('3')
    await expect(page.getByRole('columnheader', { name: 'Failures' })).toHaveCount(0)
    await expect(rows(page).nth(1)).toContainText('never retried')
    await expect(rows(page).nth(1).getByRole('link', { name: /Open a failing job/ })).toHaveCount(0)
    await expect(range(page, '7 days')).toBeDisabled()
    await expect(range(page, '7 days')).toHaveAttribute('title', 'Older than Postgres keeps finished runs: needs ClickHouse history')
    await rows(page).nth(0).getByRole('link', { name: /Open a failing job/ }).click()
    await expect(page).toHaveURL(/run=e-done-0002/)
    await expect(page).toHaveURL(/job=j-1/)
  })
})

test.describe('the performance of a pipeline', () => {
  const PERFORMANCE = '/pipelines/orders_sync?tab=performance'
  const steps = (page: Page) => page.getByRole('region', { name: 'Slowest steps' })
  const trend = (page: Page) => page.getByRole('region', { name: /^Jobs ended per/ })
  const bars = (page: Page) => trend(page).getByRole('img').locator('span')

  test('says why records were skipped, whole jobs too, and nothing when none were', async ({ page, api, server }) => {
    const reason = (step: string | null, reason: string, count: number): A.SkipReason => ({ step, reason, count, last_seen: at(-5 * 60_000) })
    api.db.history = history({
      skips: { orders_sync: { records: [reason('stamp', 'test tenant', 1200), ...Array.from({ length: 8 }, (_, i) => reason('stamp', `r${i}`, 8 - i))], jobs: [reason(null, '', 30)] } },
    })
    await now(page, api)
    await open(page, PERFORMANCE, server)
    const skips = page.getByRole('region', { name: 'Why records were skipped' })
    await expect(skips.getByRole('listitem')).toHaveCount(8)
    await expect(skips.getByRole('listitem').nth(0)).toHaveText('test tenant1,200 recordsstamp · last 5 min ago')
    await expect(skips.getByRole('listitem').nth(1)).toHaveText('No reason given30 whole jobsSkipJob · last 5 min ago')
    await expect(skips).toContainText('2 more reasons')
    expect(api.sent('GET', /\/skip-reasons$/)[0].query).toHaveProperty('from')

    api.db.history.skips = {}
    await page.getByRole('group', { name: 'Time range' }).getByRole('button', { name: '24 h' }).click()
    await expect(skips).toBeHidden()
    await expect(steps(page)).toBeVisible()
  })

  test('says how each step ran and how long it took', async ({ page, api, server }) => {
    const step = (name: string, mode: string, p95_ms: number, over: Partial<A.StepHistory> = {}): A.StepHistory => ({ step: name, mode, runs: 12, p50_ms: 20, p95_ms, p99_ms: 65_000, records_in: 400, records_out: 400, records_skipped: 0, skip_rate: 0, ...over })
    api.db.history = history({
      steps: {
        orders_sync: [
          step('look_up', 'async', 3_720_000), step('stamp', 'per_record', 900, { records_skipped: 1234 }), step('add_tax', 'sync', 450), step('old', 'batch', 40),
          step('record_type', 'validate', 30), step('eur_only', 'skipped', 2, { runs: 1 }), step('by_region', 'route', 1),
        ],
      },
    })
    await open(page, PERFORMANCE, server)
    const rows = steps(page).locator('tbody').getByRole('row')
    await expect(rows.getByRole('cell').first()).toHaveText('look_upasync batch · 12 attempts')
    await expect(rows.locator('td:first-child .sub')).toHaveText([
      'async batch · 12 attempts', 'per record · 12 attempts', 'batch · 12 attempts', 'batch · 12 attempts', 'record_type check · 12 attempts', 'not applied · 1 attempt', 'route · 12 attempts',
    ])
    await expect(rows.nth(0)).toContainText('1h 02m')
    await expect(rows.nth(0)).toContainText('1m 05s')
    await expect(rows.nth(1).getByRole('cell').last()).toHaveText('1,234')
    await expect(rows.nth(0).getByRole('cell').last()).toHaveText('—')
    await expect(rows.nth(2).locator('.hbar span')).toHaveAttribute('style', /width: 0\.01/)
  })

  test('counts jobs by the day, and by the hour over one day, a gap being none', async ({ page, api, server }) => {
    await now(page, api)
    const points = (...given: [number, number | null][]) => given.map(([t, value]) => ({ at: new Date(t).toISOString(), value }))
    const today = Date.parse('2026-12-17T00:00:00Z')
    api.db.history = history({ points: { jobs: points([today, 40], [today - 2 * DAY, 20], [today - 3 * DAY, null]), failures: points([today, 10]) } })
    await open(page, PERFORMANCE, server)
    await expect(trend(page)).toContainText('Jobs ended per day')
    await expect(trend(page)).toContainText('60 jobs · 10 failed')
    // Eight days: the range begins in the middle of the first.
    await expect(bars(page)).toHaveCount(8)
    await expect(bars(page).last()).toHaveAttribute('title', '17/12/2026, 00:00:00: 40 jobs, 10 failed')
    await expect(bars(page).last().locator('.bad')).toHaveAttribute('style', 'height: 25%;')
    await expect(bars(page).nth(5).locator('.ok')).toHaveAttribute('style', 'height: 50%;')
    await expect(bars(page).nth(6)).toHaveAttribute('title', /: 0 jobs, 0 failed$/)
    expect(asked(api, /\/timeseries$/)).toEqual({ from: at(-7 * DAY), interval: '1d', metric: 'failures' })

    api.db.history.points = { jobs: points([Date.parse('2026-12-17T12:00:00Z'), 1]), failures: [] }
    await range(page, '24 h').click()
    await expect(trend(page)).toContainText('Jobs ended per hour')
    await expect(trend(page)).toContainText('1 job · 0 failed')
    await expect(bars(page)).toHaveCount(25)
    expect(asked(api, /\/timeseries$/)).toEqual({ from: at(-DAY), interval: '1h', metric: 'failures' })
    await range(page, '30 days').click()
    await expect(bars(page)).toHaveCount(31)
  })

  test('says what it has none of', async ({ page, api, server }) => {
    api.db.history = history({ steps: {}, errors: {} })
    await open(page, PERFORMANCE, server)
    await expect(steps(page)).toContainText('No job ran a step in this range.')
    await expect(page.getByText('No failed job in this range.')).toBeVisible()
    await expect(trend(page)).toContainText('0 jobs · 0 failed')
  })

  test('a history that cannot be read is told, and one that is off says what it would add', async ({ page, api, server }) => {
    api.db.history = history()
    api.fail('GET', /\/steps$/, 503, { detail: 'ClickHouse did not answer' })
    await open(page, PERFORMANCE, server)
    const none = page.getByRole('region', { name: 'History', exact: true })
    await expect(none).toContainText('The history could not be read')
    await expect(none).toContainText('ClickHouse did not answer')
    api.db.history = null
    await page.reload()
    await expect(none).toContainText('Trends, the slowest steps and this pipeline’s top errors over 30 days.')
    await expect(none).toContainText('Needs analytics (ClickHouse history) on this deployment.')
  })

  test('the overview gives the share of runs that succeeded, never rounded up to all', async ({ page, api, server }) => {
    api.db.history = history({ pipelines: [pipelineHistory('orders_sync', { runs: 5000, success_rate: 0.9998 })] })
    await open(page, '/pipelines/orders_sync', server)
    const share = page.locator('.pipeline-facts > div').filter({ hasText: 'Runs succeeded, 7 days' })
    await expect(share).toContainText('99.9%')
    await expect(share).toContainText('5,000 runs')
  })
})

test.describe('times', () => {
  test('a next run is so far off, on that day', async ({ page, api, server }) => {
    await now(page, api)
    const next: [string, number][] = [['soon', 42_000], ['minutes', 25 * 60_000], ['tomorrow', 26.5 * HOUR], ['days', 4 * DAY + 3 * HOUR], ['next year', 40 * DAY]]
    api.db.schedules = next.map(([schedule_name, ms]) => ({ ...SCHEDULE, schedule_name, next_run_at: at(ms).replace('Z', ''), last_triggered_at: null }))
    await open(page, '/schedules', server)
    const cell = (name: string) => page.getByRole('row', { name: new RegExp(`orders_sync ?${name}`) }).getByRole('cell').nth(2)
    await expect(cell('soon')).toHaveText('in 42s Today 12:30')
    await expect(cell('minutes')).toHaveText('in 25 min Today 12:55')
    await expect(cell('tomorrow')).toHaveText('in 26 h 30 Tomorrow 15:00')
    await expect(cell('days')).toHaveText('in 4 d 3 h 21 Dec 15:30')
    await expect(cell('next year')).toHaveText('in 40 d 0 h 26 Jan 2027 12:30')
  })
})

test.describe('the counts of a run', () => {
  test('a count that changes flips the figures that are new, then rests', async ({ page, api, server }) => {
    await page.clock.install()
    const e = execution({ total_jobs: 1000, jobs_dispatched: 700, jobs_completed: 98 })
    api.db.executions = [e]
    await open(page, '/executions?run=e-run-0001', server)
    const jobs = page.getByRole('dialog').getByRole('region', { name: 'Jobs' })
    const flap = jobs.locator('.flap')
    await expect(flap).toHaveAttribute('aria-label', '98')
    await expect(flap.locator('.flip')).toHaveCount(0)
    await page.clock.pauseAt(Date.now() + 5000)
    await expect.poll(() => api.streams!.filter((s) => s.open).map((s) => s.execution)).toEqual(['e-run-0001'])
    const pushed = (jobs_completed: number) => api.streams!.find((s) => s.open)!.send('execution', stats({ ...e, jobs_completed }))
    pushed(198)
    await expect(flap).toHaveAttribute('aria-label', '198')
    await expect(flap.locator('.flip')).toHaveText(['1'])
    // The next one comes before the figures are at rest.
    pushed(203)
    await expect(flap.locator('.flip')).toHaveText(['2', '0', '3'])
    await page.clock.runFor(400)
    await expect(flap.locator('.flip')).toHaveCount(0)
    await expect(flap).toHaveText('203')
  })

  test('a paused run that planned nothing says what resuming it does', async ({ page, api, server }) => {
    api.db.executions = [execution({ state: 'paused', total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0 })]
    await open(page, '/executions?run=e-run-0001', server)
    await expect(page.getByRole('dialog').getByRole('note')).toContainText('This run has no jobs. The source had nothing to process for these parameters, so nothing was sent. Resume ends the run.')
  })
})
