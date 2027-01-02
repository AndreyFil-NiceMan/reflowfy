import type { Page } from '@playwright/test'
import { errorGroup, errorHistory, execution, history, historyStatus, listedPipeline, type FakeApi } from '../../fake/api'
import { expect, open, pick, stopClocks, test, titled } from '../fixtures'

const NOW = new Date(2026, 11, 17, 12, 0).getTime()
const HOUR = 3_600_000
const at = (minutes: number) => new Date(NOW - minutes * 60_000).toISOString().replace('Z', '')

test.use({ seed: false })
test.beforeEach(async ({ page, api }) => {
  await stopClocks(page, api, NOW)
  api.db.pipelines = ['orders_sync', 'enrich_users'].map((name) => listedPipeline({ name }))
})

const section = (page: Page) => page.getByRole('region', { name: 'Error types' })
const rows = (page: Page) => section(page).getByRole('row')
const rowOf = (page: Page, type: string) => rows(page).filter({ hasText: type })
const cells = (page: Page, type: string) => rowOf(page, type).getByRole('cell')
const range = (page: Page, name: string) => page.getByRole('group', { name: 'Time range' }).getByRole('button', { name })
const pipeline = (page: Page) => page.getByRole('combobox', { name: 'Pipeline', exact: true })
const asked = (api: FakeApi) => api.sent('GET', /^\/stats\/errors$/)
const summary = (page: Page) => section(page).locator('[data-slot=card-description]')

/** Clocks that go on from NOW, the page's by the function it returns. */
async function goOn(page: Page, api: FakeApi) {
  let gone = 0
  const real = Date.now()
  Object.defineProperty(api, 'ahead', { get: () => NOW + gone - real, configurable: true })
  await page.clock.install({ time: NOW })
  return async (ms: number) => {
    gone += ms
    await page.clock.runFor(ms)
  }
}

const key = errorGroup({ error_type: 'KeyError', count: 7, executions: 3, pipelines: ['enrich_users', 'orders_sync'], first_failed_at: at(300), last_failed_at: at(20), sample_job_id: 'j-9', sample_execution_id: 'e-9', sample_error_message: "KeyError: 'id'", over_time: [0, 5, 2] })
const http = errorGroup({ error_type: 'DestinationError', count: 1, executions: 1, first_failed_at: at(100), last_failed_at: at(100), sample_job_id: undefined, sample_execution_id: undefined })

test.describe('the last 24 hours of the manager', () => {
  test('are a row per type: how often, since when, where, and a job to open', async ({ page, api, server }) => {
    api.db.day = { groups: [key, http] }
    await open(page, '/errors', server)
    await titled(page, 'Errors')
    await expect(summary(page)).toHaveText('2 types · 8 failed jobs')
    await expect(page.getByRole('main')).toContainText('Showing the last 24 hours, which is what Postgres still holds. Needs analytics (ClickHouse history)')
    await expect(section(page).getByRole('columnheader')).toHaveText(['Error', 'Failed jobs', 'Per hour', 'Pipelines', 'Seen', ''])
    await expect(cells(page, 'KeyError').nth(0)).toHaveText("KeyErrornever retried'id'")
    await expect(cells(page, 'KeyError').nth(1)).toHaveText('7')
    // Postgres knows no failures of an earlier attempt, so none are counted.
    await expect(section(page)).toContainText('Failed jobs = latest attempt per job')
    await expect(section(page)).not.toContainText('every attempt')
    await expect(cells(page, 'KeyError').nth(4)).toHaveText('last 20 min agofirst 5 h ago · 3 runsAll runs with failed jobs')
    await expect(rowOf(page, 'DestinationError')).toContainText('1 run')
    await expect(rowOf(page, 'DestinationError')).not.toContainText('never retried')
    await expect(rowOf(page, 'DestinationError').getByRole('link')).toHaveText(['orders_sync', 'All runs with failed jobs'])
    await expect(rowOf(page, 'KeyError').getByRole('link', { name: 'enrich_users' })).toHaveAttribute('href', '#/pipelines/enrich_users')
    expect(asked(api).at(-1)!.query).toEqual({ since: new Date(NOW - 24 * HOUR).toISOString(), parts: '24' })

    await rowOf(page, 'KeyError').getByRole('link', { name: 'Open a failing job' }).click()
    await expect(page).toHaveURL(/#\/errors\?run=e-9&view=errors&job=j-9$/)
    await page.goBack()
    await expect(rowOf(page, 'KeyError')).toBeVisible()
    await expect(page).toHaveURL(/#\/errors$/)
  })

  test('name the first pipelines a type hit, and the rest on demand, by keyboard too', async ({ page, api, server }) => {
    const names = Array.from({ length: 45 }, (_, i) => `orders_region_${String(i + 1).padStart(2, '0')}`)
    api.db.day = { groups: [{ ...key, pipelines: names }, { ...http, pipelines: names.slice(0, 3) }] }
    await open(page, '/errors', server)
    await expect(rowOf(page, 'DestinationError').getByRole('link', { name: 'orders_region' })).toHaveText(names.slice(0, 3))
    await expect(rowOf(page, 'KeyError').getByRole('link', { name: 'orders_region' })).toHaveText(names.slice(0, 2))
    const height = () => rowOf(page, 'KeyError').evaluate((r) => (r as HTMLElement).offsetHeight)
    expect(await height()).toBeLessThan(120)

    const more = rowOf(page, 'KeyError').getByRole('button', { name: 'and 43 more' })
    await more.focus()
    await page.keyboard.press('Enter')
    const rest = page.getByRole('dialog', { name: '43 more pipelines' })
    await expect(rest.getByRole('link')).toHaveText(names.slice(2))
    await expect(rest.getByRole('link').first()).toBeFocused()
    await page.keyboard.press('Escape')
    await expect(rest).toHaveCount(0)
    await expect(more).toBeFocused()
    await page.keyboard.press('Enter')
    await rest.getByRole('link', { name: 'orders_region_45' }).click()
    await expect(page).toHaveURL(/#\/pipelines\/orders_region_45/)
  })

  test('offer no longer range, whatever the address asks for', async ({ page, api, server }) => {
    api.db.day = { groups: [http] }
    await open(page, '/errors?range=30d', server)
    await expect(range(page, '24 h')).toHaveAttribute('aria-pressed', 'true')
    for (const name of ['7 days', '30 days']) {
      await expect(range(page, name)).toBeDisabled()
      await expect(range(page, name)).toHaveAttribute('title', /needs ClickHouse history$/)
    }
    // Without counts per hour there is no column for them.
    await expect(rows(page)).toHaveCount(2)
    await expect(section(page).getByRole('columnheader', { name: /^Per/ })).toHaveCount(0)
  })

  test('are asked for of the picked pipeline alone, which the address keeps', async ({ page, api, server }) => {
    api.db.day = { groups: [key, http] }
    await open(page, '/errors', server)
    await expect(summary(page)).toHaveText('2 types · 8 failed jobs')
    // What the manager answers for one pipeline.
    api.db.day = { groups: [{ ...key, count: 2, pipelines: ['enrich_users'] }] }
    await pick(page, pipeline(page), 'enrich_users')
    await expect(summary(page)).toHaveText('1 type · 2 failed jobs')
    expect(asked(api).at(-1)!.query).toMatchObject({ pipeline: 'enrich_users' })
    await expect(page).toHaveURL(/\?pipeline=enrich_users$/)
    await page.reload()
    await expect(pipeline(page)).toHaveText('enrich_users')
    await expect(summary(page)).toHaveText('1 type · 2 failed jobs')
    api.db.day = { groups: [key, http] }
    await pick(page, pipeline(page), 'All pipelines')
    await expect(page).toHaveURL(/#\/errors$/)
    await expect(summary(page)).toHaveText('2 types · 8 failed jobs')
    expect(asked(api).at(-1)!.query).not.toHaveProperty('pipeline')
  })

  test('are not made up from the runs in hand where the manager has no such count', async ({ page, api, server }) => {
    api.db.day = null
    api.db.executions = [execution({ execution_id: 'a', state: 'failed', created_at: at(60), completed_at: at(50), jobs_failed: 2, error_message: 'DestinationError: HTTP 503' })]
    await open(page, '/errors', server)
    await expect(summary(page)).toHaveText('not known')
    await expect(rowOf(page, 'DestinationError')).toHaveCount(0)
  })

  test('are none when nothing failed, and are being read until then', async ({ page, api, server }) => {
    api.db.day = { groups: [] }
    const release = server.hold('GET', /^\/stats\/errors$/)
    await open(page, '/errors', server)
    await expect(summary(page)).toHaveText('reading')
    await expect(section(page).getByLabel('Loading')).toBeVisible()
    release()
    await expect(section(page)).toContainText('No errors in this range')
    await expect(section(page)).toContainText('Widen the range or pick another pipeline.')
    await expect(summary(page)).toHaveText('0 types · 0 failed jobs')
  })

  test('are not known when they cannot be read, and no other pipeline\'s are shown for them', async ({ page, api, server }) => {
    api.db.day = { groups: [key, http] }
    await open(page, '/errors', server)
    await expect(summary(page)).toHaveText('2 types · 8 failed jobs')
    const heal = api.fail('GET', /^\/stats\/errors$/, 502, { detail: 'The manager is unavailable' })
    await pick(page, pipeline(page), 'enrich_users')
    await expect(section(page).getByRole('alert')).toHaveText('The last 24 hours could not be read: The manager is unavailable')
    await expect(summary(page)).toHaveText('not known')
    await expect(rows(page)).toHaveCount(0)
    await expect(section(page)).not.toContainText('No errors in this range')
    // Back to the one that was read, once it can be again.
    heal()
    await pick(page, pipeline(page), 'All pipelines')
    await expect(section(page).getByRole('alert')).toHaveCount(0)
    await expect(summary(page)).toHaveText('2 types · 8 failed jobs')
  })

  test('stay on the screen when a later read fails, which is said once', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.day = { groups: [key] }
    await open(page, '/errors', server)
    await pass(400)
    await expect(rowOf(page, 'KeyError')).toBeVisible()
    api.fail('GET', /^\/stats\/errors$/, 502, { detail: 'The manager is unavailable' })
    await pass(16_000)
    await expect(section(page).getByRole('alert')).toHaveText('The last 24 hours could not be read again: The manager is unavailable')
    await expect(cells(page, 'KeyError').nth(1)).toHaveText('7')

    // With nothing answering, the bar at the top says so for the whole page.
    await server.down()
    await pass(16_000)
    await expect(section(page).getByRole('alert')).toHaveCount(0)
    await expect(cells(page, 'KeyError').nth(1)).toHaveText('7')
  })
})

test.describe('with history', () => {
  const kept = (over = {}) =>
    history({
      errors: {
        orders_sync: [errorHistory({ failures: 9, failed_jobs: 4, runs: 2, first_seen: `${at(5 * 24 * 60)}Z`, last_seen: `${at(30)}Z` })],
        enrich_users: [
          errorHistory({ failures: 2, failed_jobs: 2, runs: 1, first_seen: `${at(60)}Z`, last_seen: `${at(5)}Z`, sample_job_id: 'j-2', sample_execution_id: 'e-2' }),
          errorHistory({ error_type: 'KeyError', failures: 1, failed_jobs: 1, runs: 1, sample_message: null, sample_job_id: undefined }),
        ],
      },
      ...over,
    })
  const read = (api: FakeApi) => api.sent('GET', /^\/analytics\/errors$/)

  test('count every attempt over the range, across pipelines or of one', async ({ page, api, server }) => {
    api.db.history = kept()
    await open(page, '/errors', server)
    await expect(summary(page)).toHaveText('2 types · 7 failed jobs')
    await expect(page.getByRole('main')).not.toContainText('Showing the last 24 hours')
    await expect(page.getByRole('main')).toContainText(/synced \d+ s ago/)
    await expect(cells(page, 'DestinationError').nth(1)).toHaveText('6')
    await expect(cells(page, 'DestinationError').nth(2)).toHaveText('11')
    await expect(section(page)).toContainText('Failed jobs = latest attempt per job · failures = every attempt')
    await expect(rowOf(page, 'DestinationError')).toContainText('last 5 min agofirst 5 d ago · 3 runs')
    await expect(rowOf(page, 'DestinationError').getByRole('link', { name: 'Open a failing job' })).toHaveAttribute('href', '#/errors?run=e-2&view=errors&job=j-2')
    await expect(rowOf(page, 'KeyError').getByRole('link', { name: 'Open a failing job' })).toHaveCount(0)
    // Executions knows neither the type nor the range, so its list is no count of these 3 runs.
    const runs = rowOf(page, 'DestinationError').getByRole('link', { name: 'All runs with failed jobs' })
    await expect(rowOf(page, 'DestinationError').getByRole('link', { name: '3 runs' })).toHaveCount(0)
    await expect(runs).toHaveAttribute('href', /^#\/executions\?pipeline=orders_sync.*&jobs=failed$/)
    await expect(section(page).getByRole('columnheader', { name: 'Per hour' })).toBeVisible()
    expect(read(api)[0].query).toEqual({ from: new Date(NOW - 24 * HOUR).toISOString(), parts: '24' })

    await range(page, '7 days').click()
    await expect(section(page).getByRole('columnheader', { name: 'Per day' })).toBeVisible()
    await expect(page).toHaveURL(/\?range=7d$/)
    expect(read(api).at(-1)!.query).toEqual({ from: new Date(NOW - 7 * 24 * HOUR).toISOString(), parts: '7' })
    await pick(page, pipeline(page), 'orders_sync')
    await expect(summary(page)).toHaveText('1 type · 4 failed jobs')
    await expect(page).toHaveURL(/\?range=7d&pipeline=orders_sync$/)
    expect(api.sent('GET', /^\/analytics\/pipelines\/orders_sync\/errors$/).at(-1)!.query.parts).toBe('7')

    await page.reload()
    await expect(range(page, '7 days')).toHaveAttribute('aria-pressed', 'true')
    await expect(summary(page)).toHaveText('1 type · 4 failed jobs')
    await range(page, '24 h').click()
    await expect(page).toHaveURL(/\?pipeline=orders_sync$/)
  })

  test('is not guessed to be off before the API has said', async ({ page, api, server }) => {
    api.db.history = kept()
    api.db.day = { groups: [key] }
    const release = server.hold('GET', /^\/analytics\/status$/)
    await open(page, '/errors', server)
    await expect(page.getByRole('main')).toContainText('Error types')
    await expect(summary(page)).toHaveText('reading')
    await expect(page.getByRole('main')).not.toContainText('Showing the last 24 hours')
    release()
    await expect(summary(page)).toHaveText('2 types · 7 failed jobs')
    // Nor is Postgres asked for its hours, which nothing shows.
    expect(asked(api)).toHaveLength(0)
  })

  test('offers the ranges that are kept', async ({ page, api, server }) => {
    api.db.history = kept({ status: historyStatus({ retention_days: 14, max_range_days: 14 }) })
    await open(page, '/errors?range=30d', server)
    await expect(range(page, '7 days')).toBeEnabled()
    await expect(range(page, '30 days')).toBeDisabled()
    await expect(range(page, '30 days')).toHaveAttribute('title', 'This deployment keeps 14 days of history')
    await expect(range(page, '24 h')).toHaveAttribute('aria-pressed', 'true')
  })

  test('that does not answer is said to, with no count in its place', async ({ page, api, server }) => {
    api.db.history = kept()
    api.db.day = { groups: [key] }
    api.fail('GET', /^\/analytics\/errors$/, 503, { detail: 'ClickHouse did not answer' })
    await open(page, '/errors', server)
    await expect(section(page).getByRole('heading', { name: 'The history could not be read' })).toBeVisible()
    await expect(section(page)).toContainText('ClickHouse did not answer')
    await expect(summary(page)).toHaveText('not known')
    await expect(rows(page)).toHaveCount(0)
  })

  test('is read again while the page is open, a month more rarely than a day', async ({ page, api, server }) => {
    const pass = await goOn(page, api)
    api.db.history = kept()
    await open(page, '/errors', server)
    await pass(400)
    await expect(cells(page, 'KeyError').nth(1)).toHaveText('1')
    api.db.history.errors.enrich_users[1].failed_jobs = 55
    await pass(15_500)
    await expect(cells(page, 'KeyError').nth(1)).toHaveText('55')
    const heal = api.fail('GET', /^\/analytics\/errors$/, 503, { detail: 'ClickHouse did not answer' })
    await pass(15_500)
    await expect(section(page).getByRole('alert')).toHaveText('The history could not be read again: ClickHouse did not answer')
    await expect(cells(page, 'KeyError').nth(1)).toHaveText('55')
    heal()

    await range(page, '30 days').click()
    await pass(400)
    await expect(section(page).getByRole('columnheader', { name: 'Per day' })).toBeVisible()
    const n = read(api).length
    await pass(16_000)
    expect(read(api)).toHaveLength(n)
    await pass(45_000)
    await expect.poll(() => read(api).length).toBe(n + 1)
  })
})
