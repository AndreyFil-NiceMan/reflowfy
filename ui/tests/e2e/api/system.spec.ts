import type { Page } from '@playwright/test'
import { ago, dlqRow, history, historyStatus, processUsage, systemHealth } from '../../fake/api'
import { expect, open, test, titled } from '../fixtures'

const card = (page: Page, name: string) => page.getByRole('region', { name, exact: true })
const services = (page: Page) => page.getByRole('list', { name: 'Service health' }).getByRole('listitem')
/** One of the four numbers under the services. */
const stat = (page: Page, name: string) => page.getByRole('main').locator('[data-slot=card]').filter({ has: page.getByText(name, { exact: true }) })
const telemetry = { status: historyStatus({ telemetry: true }) }

test.describe('the services', () => {
  test('each has its state and what the manager says of it', async ({ page, api, server }) => {
    api.db.health = systemHealth()
    await open(page, '/system', server)
    await titled(page, 'System')
    await expect(services(page)).toHaveText([
      /^APIreflowfy-api 9\.9\.9$/,
      /^Managerreflow-manager 9\.9\.9$/,
      /^Postgres31 of 200 connections · 1\.2 ms$/,
      /^Kafkareflow\.jobs lag 2,184 over 3 partitions$/,
      /^Workers2 online · 1 busy · 1 stale · partition 2 held by no worker$/,
    ])
    await expect(services(page).nth(4).getByRole('img', { name: 'degraded' })).toBeVisible()
    await expect(services(page).nth(1).getByRole('img', { name: 'ok' })).toBeVisible()
  })

  test('one of a newer manager keeps the name it came with', async ({ page, api, server }) => {
    api.db.health = systemHealth({ components: [{ name: 'object_store', status: 'down', detail: 'no answer in 5 s' }] })
    await open(page, '/system', server)
    const store = services(page).nth(1)
    await expect(store).toHaveText('object_storeno answer in 5 s')
    await expect(store.getByRole('img', { name: 'down' })).toBeVisible()
  })

  test('a manager from before the health check is said to answer, and its workers are not known', async ({ page, server }) => {
    await open(page, '/system', server)
    await expect(services(page)).toHaveText(['APIreflowfy-api 9.9.9', 'Manageranswering through the API'])
    await expect(stat(page, 'Workers online')).toContainText('—the manager has not said')
    await expect(card(page, 'Workers')).toBeHidden()
  })

  test('the manager is down while the API cannot reach it, and up again after', async ({ page, api, server }) => {
    await page.clock.install()
    api.streams = null
    api.db.health = systemHealth()
    await open(page, '/system', server)
    await expect(services(page)).toHaveCount(5)
    const heal = api.fail('GET', /^\/(executions|system\/health)$/, 502, { error: 'The manager is unavailable' })
    await page.clock.runFor(16_000)
    await expect(services(page)).toHaveText(['APIreflowfy-api 9.9.9', 'ManagerThe manager is unavailable'])
    await expect(services(page).nth(0).getByRole('img', { name: 'degraded' })).toBeVisible()
    await expect(services(page).nth(1).getByRole('img', { name: 'down' })).toBeVisible()
    heal()
    await page.clock.runFor(16_000)
    await expect(services(page)).toHaveCount(5)
  })

  test('opened while the manager is down, the page says so and shows no number it did not read', async ({ page, api, server }) => {
    await page.clock.install()
    api.streams = null
    api.db.health = systemHealth()
    // The API answers for itself, and for every route of the manager that it cannot be reached.
    const heal = api.fail('GET', /^\/(?!config$|pipelines$)/, 502, { error: 'The manager is unavailable' })
    await open(page, '/system', server)
    await expect(services(page)).toHaveText(['APIreflowfy-api 9.9.9', 'ManagerThe manager is unavailable'])
    await expect(services(page).nth(1).getByRole('img', { name: 'down' })).toBeVisible()
    await expect(stat(page, 'Workers online')).toContainText('—the manager has not said')
    for (const name of ['DLQ depth', 'Log lines dropped · 24 h', 'History sync lag']) await expect(stat(page, name)).toContainText('—could not be read')
    await expect(card(page, 'History sync')).toContainText('It could not be read whether this deployment has analytics')
    await expect(card(page, 'Processes')).toContainText('It could not be read whether this deployment has telemetry')
    await expect(page.getByRole('link', { name: 'How to turn it on' })).toHaveCount(0)
    heal()
    await page.clock.runFor(16_000)
    await expect(services(page)).toHaveCount(5)
    await expect(stat(page, 'DLQ depth')).toContainText('10 due now')
    await expect(page.getByText('Live only (Postgres)')).toBeVisible()
  })

  test('nothing is said of the manager before its first answer', async ({ page, server }) => {
    const release = server.hold('GET', /^\/(?!config$)/)
    await open(page, '/system', server)
    await expect(services(page)).toHaveText(['APIreflowfy-api 9.9.9'])
    await expect(stat(page, 'DLQ depth')).toContainText('—reading')
    release()
    await expect(services(page)).toHaveText(['APIreflowfy-api 9.9.9', 'Manageranswering through the API'])
  })
})

test.describe('the workers', () => {
  test('each shows what it holds, runs and has done, and when it last beat', async ({ page, api, server }) => {
    api.db.health = systemHealth()
    api.db.health.workers![1].status = 'stopped'
    api.db.health.workers![1].partitions = []
    api.db.health.workers![1].job_outcomes = {}
    await open(page, '/system', server)
    await expect(stat(page, 'Workers online')).toContainText('21 busy · 3 partitions')
    const rows = card(page, 'Workers').getByRole('row')
    await expect(rows).toHaveCount(4)
    await expect(rows.nth(1).getByRole('cell')).toHaveText(['worker-a', 'online', '0', 'j-0042', '41 · 2', /s ago$/])
    await expect(rows.nth(2).getByRole('cell')).toHaveText(['worker-b', 'stopped', '—', 'idle', '0 · 0', /s ago$/])
    await expect(rows.nth(3).getByRole('cell')).toHaveText(['worker-c', 'stale', '2', 'idle', '41 · 0', /3 min ago$/])
    // Every outcome it counted, and its whole ID, on hover.
    await expect(rows.nth(1).getByRole('cell').nth(4)).toHaveAttribute('title', 'completed 41 · failed 2 · redelivered 1')
    await expect(rows.nth(1).getByRole('cell').first()).toHaveAttribute('title', 'worker-a:1:abcd1234')
  })

  test('a local deployment has none', async ({ page, api, server }) => {
    api.db.health = systemHealth({ status: 'ok', mode: 'local', components: [{ name: 'workers', status: 'ok', detail: 'jobs run in the manager (local mode)' }], workers: [] })
    await open(page, '/system', server)
    await expect(card(page, 'Workers')).toContainText('Local mode: the manager runs every job itself')
    await expect(stat(page, 'Workers online')).toContainText('local mode: the manager runs the jobs')
  })

  test('none that reported is not the same as none that could be read', async ({ page, api, server }) => {
    await page.clock.install()
    const none = systemHealth({ workers: [], components: [{ name: 'workers', status: 'down', detail: 'no worker online', online: 0, busy: 0, stale: 0 }] })
    api.db.health = none
    await open(page, '/system', server)
    await expect(card(page, 'Workers')).toContainText('No worker has reported in the last hour.')
    await expect(stat(page, 'Workers online')).toContainText('00 busy')
    api.db.health = systemHealth({ status: 'down', workers: [], components: [{ name: 'workers', status: 'down', detail: 'unknown: worker rows unreadable' }] })
    await page.clock.runFor(15_000)
    await expect(card(page, 'Workers')).toContainText('The workers could not be read, so it is not known which are online.')
    await expect(stat(page, 'Workers online')).toContainText('—could not be read')
  })
})

test('the DLQ is counted, and what of it is due', async ({ page, api, server }) => {
  api.db.dlq.push(dlqRow({ id: 8, scheduled_at: ago(5) }), dlqRow({ id: 9, status: 'cancelled', scheduled_at: ago(9) }))
  await open(page, '/system', server)
  await expect(stat(page, 'DLQ depth')).toContainText('21 due now')
})

test.describe('the history sync', () => {
  test('a deployment without history says what it goes without, and how to turn it on', async ({ page, api, server }) => {
    const release = server.hold('GET', /^\/analytics\/status$/)
    await open(page, '/system', server)
    // Until the API has said so, neither "off" nor "on" is claimed.
    await expect(stat(page, 'History sync lag')).toContainText('reading')
    await expect(stat(page, 'Log lines dropped · 24 h')).toContainText('reading')
    await expect(page.getByText('Live only (Postgres)')).toBeHidden()
    await expect(page.getByRole('link', { name: 'How to turn it on' })).toHaveCount(0)
    release()
    await expect(page.getByText('Live only (Postgres)')).toBeVisible()
    await expect(stat(page, 'History sync lag')).toContainText('—analytics off')
    await expect(stat(page, 'Log lines dropped · 24 h')).toContainText('—needs telemetry')
    await expect(card(page, 'History sync')).toContainText('Needs analytics (ClickHouse history) on this deployment.')
    await expect(card(page, 'Processes')).toContainText('Needs telemetry (the collector) on this deployment.')
    // Off is a setting: it is asked once.
    expect(api.sent('GET', /^\/analytics\/status$/)).toHaveLength(1)
    await card(page, 'History sync').getByRole('link', { name: 'How to turn it on' }).click()
    await expect(page).toHaveURL(/#\/settings#data$/)
  })

  test('each stream shows how far behind it is and what waits', async ({ page, api, server }) => {
    api.db.history = history()
    const { streams } = api.db.history.status
    streams[2].synced_until = null
    streams.push({ stream: 'audits', synced_until: ago(120), last_copied_at: null, lag_seconds: 2.6, pending_rows: 1 })
    await open(page, '/system', server)
    await expect(page.getByText('History (ClickHouse)')).toBeVisible()
    await expect(stat(page, 'History sync lag')).toContainText('4 severy 10 s')
    const rows = card(page, 'History sync').getByRole('row')
    await expect(rows).toHaveCount(5)
    await expect(rows.nth(1).getByRole('cell')).toHaveText(['executions', 'executions', '0 s', '—', /ago$/])
    await expect(rows.nth(2).getByRole('cell')).toHaveText(['jobs', 'job_outcomes + job_steps', '4 s', '12 rows', /ago$/])
    await expect(rows.nth(3).getByRole('cell').last()).toHaveText('nothing yet')
    // A stream of a newer manager.
    await expect(rows.nth(4).getByRole('cell')).toHaveText(['audits', 'audits', '3 s', '1 row', /2 h ago$/])
  })

  for (const [stream, says] of [['jobs', 'last pass failed: SchemaNotReady (jobs)'], [null, /last pass failed: SchemaNotReady$/]] as const) {
    test(`its last failure is named, ${stream ? 'with' : 'without'} the stream`, async ({ page, api, server }) => {
      api.db.history = history({ status: historyStatus({ last_error_type: 'SchemaNotReady', last_error_stream: stream }) })
      await open(page, '/system', server)
      await expect(stat(page, 'History sync lag')).toContainText(says)
    })
  }

  test('a history split over several servers is said here and beside its numbers', async ({ page, api, server }) => {
    api.db.history = history({ status: historyStatus({ last_error_type: 'HistorySplit', last_error_stream: 'split' }) })
    await open(page, '/system', server)
    await expect(stat(page, 'History sync lag')).toContainText('stopped: the history is split')
    await expect(card(page, 'History sync').getByRole('alert')).toContainText('until it points at one server, or at the replicas of one shard')
    await page.goto(page.url().replace('#/system', '#/errors'))
    await expect(page.getByText('history is split over several servers, so these numbers change')).toBeVisible()
    await expect(page.getByText(/synced \d+ s ago/)).toBeHidden()
  })

  test('a status that cannot be read once leaves what was known', async ({ page, api, server }) => {
    await page.clock.install()
    const heal = api.fail('GET', /^\/analytics\/status$/, 503)
    await open(page, '/system', server)
    // Neither "off" nor "on" was said.
    await expect(stat(page, 'History sync lag')).toContainText('—could not be read')
    await expect(page.getByText('Live only (Postgres)')).toBeHidden()
    heal()
    api.db.history = history()
    await page.clock.runFor(15_000)
    await expect(page.getByText('History (ClickHouse)')).toBeVisible()
    api.fail('GET', /^\/analytics\/status$/, 503)
    await page.clock.runFor(15_000)
    await expect.poll(() => api.sent('GET', /^\/analytics\/status$/).length).toBeGreaterThan(2)
    await expect(page.getByText('History (ClickHouse)')).toBeVisible()
  })
})

test.describe('telemetry', () => {
  test('each process shows what it uses now, and one that has gone uses nothing', async ({ page, api, server }) => {
    api.db.history = history({
      ...telemetry,
      system: {
        available: true,
        processes: [
          processUsage('worker-1:9100'),
          processUsage('worker-2:9100', { logs_dropped: 1200, last_seen_at: `${ago(10)}Z` }),
          processUsage('manager-0:8001', { service: 'reflow-manager', cpu_cores: [], memory_bytes: [{ at: `${ago(1)}Z`, value: null }] }),
        ],
        dlq_depth: [],
      },
    })
    await open(page, '/system', server)
    const rows = card(page, 'Processes').getByRole('row')
    await expect(rows).toHaveCount(4)
    await expect(rows.nth(1).getByRole('cell')).toHaveText(['worker-1:9100', 'worker', '0.25 cores', '256 MiB', '0', /s ago$/])
    await expect(rows.nth(2).getByRole('cell')).toHaveText(['worker-2:9100', 'worker', '—', '—', '1,200', '10 min ago'])
    await expect(rows.nth(3).getByRole('cell')).toHaveText(['manager-0:8001', 'reflow-manager', '—', '—', '0', /s ago$/])
    await expect(stat(page, 'Log lines dropped · 24 h')).toContainText('1,200Elasticsearch was slower than the logs, or down')
    // The hour of the table, and the day the lines are counted over.
    const hours = api.sent('GET', /^\/analytics\/system$/).map((c) => Math.round((Date.now() - Date.parse(c.query.from)) / 3_600_000))
    expect([...new Set(hours)].sort((a, b) => a - b)).toEqual([1, 24])
  })

  test('nothing scraped, nothing lost and nothing read are three things', async ({ page, api, server }) => {
    await page.clock.install()
    api.db.history = history({ ...telemetry, system: { available: true, processes: [], dlq_depth: [] } })
    const release = server.hold('GET', /^\/analytics\/system$/)
    await open(page, '/system', server)
    await expect(page.getByText('History + telemetry')).toBeVisible()
    await expect(stat(page, 'Log lines dropped · 24 h')).toContainText('—reading')
    release()
    await expect(card(page, 'Processes')).toContainText('Nothing was scraped in the last hour. Is the collector running?')
    await expect(stat(page, 'Log lines dropped · 24 h')).toContainText('0none was lost')
  })

  test('it says why the metrics could not be read', async ({ page, api, server }) => {
    api.db.history = history(telemetry)
    api.fail('GET', /^\/analytics\/system$/, 503, { detail: 'ClickHouse did not answer' })
    await open(page, '/system', server)
    await expect(card(page, 'Processes')).toContainText('The metrics could not be read: ClickHouse did not answer')
    await expect(stat(page, 'Log lines dropped · 24 h')).toContainText('—could not be read')
  })

  test('without metrics in its answer it does not invent any', async ({ page, api, server }) => {
    api.db.history = history(telemetry)
    await open(page, '/system', server)
    await expect(card(page, 'Processes')).toContainText('Nothing was scraped in the last hour.')
    await expect(stat(page, 'Log lines dropped · 24 h')).toContainText('—telemetry is off')
  })
})
