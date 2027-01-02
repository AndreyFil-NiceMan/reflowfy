import type { Page } from '@playwright/test'
import { ago, execution, history, listedPipeline, pipelineHistory, type FakeApi } from '../../fake/api'
import { expect, open, openPipelines, pick, test, titled } from '../fixtures'

const row = (page: Page, name: string) => page.getByRole('row').filter({ has: page.getByRole('link', { name, exact: true }) })
const names = (page: Page) => page.locator('.pipeline-row').getByRole('link').filter({ hasNotText: 'Run' })
const state = (page: Page, name: RegExp) => page.getByRole('group', { name: 'State' }).getByRole('button', { name })
const folder = (page: Page, name: string) => page.getByRole('button', { name: new RegExp(`^${name}, `) })
const search = (page: Page) => page.getByRole('textbox', { name: 'Filter pipelines' })

/** Six pipelines in three folders: failing, running, paused, completed and two never run. */
function catalog(api: FakeApi) {
  const at = (name: string, in_: string, over: Parameters<typeof listedPipeline>[0] = {}) => listedPipeline({ name, folder: in_, run_path: `/pipelines/${in_}/${name}/run`, ...over })
  api.db.pipelines = [
    at('broken', 'sales', { source: { type: 'ElasticSource', config: {} }, destination: { type: 'KafkaDestination' } }),
    at('busy', 'sales', { source: { type: 'S3Source', config: {} }, destination: { type: 'KafkaDestination, S3Destination' } }),
    at('halted', 'crm', { description: 'Contacts to the mailer', source: { type: 'IDBasedAPISource', config: {} }, destination: { type: 'ApiDestination' } }),
    at('fine', 'crm', { source: { type: 'ElasticSource', config: {} }, destination: { type: 'S3Destination' } }),
    at('fresh', 'ops'),
  ]
  api.db.schedules = [
    { ...api.db.schedules[0], pipeline_name: 'halted', schedule_name: 'eu', paused: true },
    { ...api.db.schedules[0], pipeline_name: 'halted', schedule_name: 'us', last_triggered_at: null },
    { ...api.db.schedules[0], pipeline_name: 'fine', schedule_name: 'only', paused: true, last_triggered_at: null },
  ]
  api.db.executions = [
    execution({ execution_id: 'e-1', pipeline_name: 'broken', state: 'failed', jobs_failed: 2, created_at: ago(30), completed_at: ago(20) }),
    execution({ execution_id: 'e-2', pipeline_name: 'busy', created_at: ago(3) }),
    execution({ execution_id: 'e-3', pipeline_name: 'fine', state: 'completed', created_at: ago(9), completed_at: ago(8) }),
    execution({ execution_id: 'e-4', pipeline_name: 'halted', state: 'completed', created_at: ago(9), completed_at: ago(8) }),
  ]
}

test('lists what the API registered, by folder, with the last and the next run of each', async ({ page, api, server }) => {
  api.db.executions = api.db.executions.filter((e) => e.pipeline_name !== 'enrich_users')
  api.db.schedules[0].next_run_at = ago(-3 * 60 - 0.5)
  await openPipelines(page, server)
  await titled(page, 'Pipelines')
  await expect(page.getByText('2 in 2 folders')).toBeVisible()
  await expect(row(page, 'orders_sync')).not.toContainText('Orders from the shop database to Kafka')
  await expect(row(page, 'orders_sync')).toContainText(/Running\s*5 min ago/)
  await expect(row(page, 'orders_sync')).toContainText('in 3 h')
  await expect(row(page, 'orders_sync')).toContainText('daily at 02:00 UTC')
  await expect(row(page, 'enrich_users')).toContainText('Never run')
  await expect(row(page, 'enrich_users')).toContainText('On demand')
  await expect(page.getByRole('columnheader')).toHaveText(['Pipeline', 'From and to', 'Last run', 'Next run', 'Actions'])
  // One at the root of the project is in the folder Swagger tags it with.
  await expect(folder(page, 'pipelines')).toHaveAccessibleName('pipelines, 1 pipeline')
})

test('narrows the list by state, each choice saying how many it would leave', async ({ page, api, server }) => {
  catalog(api)
  await openPipelines(page, server)
  await expect(names(page)).toHaveText(['halted', 'fine', 'fresh', 'broken', 'busy'])
  await expect(page.getByRole('group', { name: 'State' }).getByRole('button')).toHaveText(['All5', 'Failing1', 'Running1', 'Schedule paused2', 'Never run1'])
  await expect(row(page, 'broken')).toContainText('2 jobs failed')
  await expect(row(page, 'halted')).toContainText('1 of 2 paused')
  await expect(row(page, 'halted')).toContainText('daily at 02:00 UTC')
  await expect(row(page, 'fine')).toContainText('Paused')
  for (const [choice, left] of [[/^Failing/, ['broken']], [/^Running/, ['busy']], [/^Schedule paused/, ['halted', 'fine']], [/^Never run/, ['fresh']]] as const) {
    await state(page, choice).click()
    await expect(names(page)).toHaveText([...left])
  }
  // Pressing the chosen one again keeps it.
  await state(page, /^Never run/).click()
  await expect(names(page)).toHaveText(['fresh'])
  await page.getByRole('button', { name: 'Clear filters' }).click()
  await expect(names(page)).toHaveCount(5)
  await expect(page.getByRole('button', { name: 'Clear filters' })).toHaveCount(0)
})

test('narrows it by source, destination and text together, and starts over', async ({ page, api, server }) => {
  catalog(api)
  await openPipelines(page, server)
  const source = page.getByRole('combobox', { name: 'Source' })
  await source.click()
  await expect(page.getByRole('option')).toHaveText(['Any source', 'ElasticSource', 'IDBasedAPISource', 'S3Source', 'source'])
  await page.getByRole('option', { name: 'ElasticSource' }).click()
  await expect(names(page)).toHaveText(['fine', 'broken'])
  // One of several destinations is found by each of them.
  await pick(page, source, 'Any source')
  await pick(page, page.getByRole('combobox', { name: 'Destination' }), 'S3Destination')
  await expect(names(page)).toHaveText(['fine', 'busy'])
  await search(page).fill('BUS')
  await expect(names(page)).toHaveText(['busy'])
  await expect(state(page, /^All/)).toHaveText('All1')
  await expect(state(page, /^Failing/)).toHaveText('Failing0')
  await search(page).fill('nothing-like-this')
  await expect(page.getByText('No pipeline matches')).toBeVisible()
  await expect(page.getByRole('table')).toHaveCount(0)
  await page.getByRole('button', { name: 'Clear filters' }).last().click()
  await expect(search(page)).toHaveValue('')
  await expect(names(page)).toHaveCount(5)
  // What an icon stands for, a description and a folder are found by their words too.
  for (const [typed, left] of [['http api', ['halted']], ['mailer', ['halted']], ['sales', ['broken', 'busy']], ['chosen per job', ['fresh']]] as const) {
    await search(page).fill(typed)
    await expect(names(page)).toHaveText([...left])
  }
})

test('a pipeline opens in a panel over the list, and Back returns to the list as it was', async ({ page, api, server }) => {
  catalog(api)
  await openPipelines(page, server)
  await search(page).fill('b')
  await row(page, 'busy').getByRole('cell').nth(1).click()
  await expect(page).toHaveURL(/#\/pipelines\/busy$/)
  await titled(page, 'busy')
  await expect(page.getByRole('dialog', { name: 'busy' })).toBeVisible()
  await page.goBack()
  await expect(page.getByRole('dialog')).toBeHidden()
  await expect(page).toHaveURL(/#\/pipelines$/)
  await expect(search(page)).toHaveValue('b')

  // By keyboard, from the name.
  await page.getByRole('link', { name: 'broken', exact: true }).press('Enter')
  const panel = page.getByRole('dialog', { name: 'broken' })
  await panel.getByRole('button', { name: 'Close' }).click()
  await expect(page).toHaveURL(/#\/pipelines$/)

  await page.getByRole('link', { name: 'Run broken' }).click()
  await expect(page).toHaveURL(/#\/pipelines\/broken\/run$/)
  await titled(page, 'Run broken')
  await page.getByRole('dialog', { name: 'Run broken' }).getByRole('button', { name: 'Close' }).click()
  await expect(page).toHaveURL(/#\/pipelines$/)
  await expect(search(page)).toHaveValue('b')
})

test.describe('Folders', () => {
  test('start closed, say what is wrong in them, and stay open after a reload once opened', async ({ page, api, server }) => {
    catalog(api)
    await open(page, '/pipelines', server)
    await expect(page.locator('.folder-toggle')).toHaveText(['crm2 pipelines', 'ops1 pipeline', 'sales2 pipelines'])
    await expect(names(page)).toHaveCount(0)
    const sales = page.getByRole('row').filter({ has: folder(page, 'sales') })
    await expect(sales).toContainText('1 failing1 running')
    await expect(page.getByRole('row').filter({ has: folder(page, 'ops') })).not.toContainText(/failing|running/)
    await folder(page, 'crm').click()
    await expect(folder(page, 'crm')).toHaveAttribute('aria-expanded', 'true')
    await expect(names(page)).toHaveText(['halted', 'fine'])

    await page.reload()
    await expect(names(page)).toHaveText(['halted', 'fine'])
    await expect(sales).toContainText('1 failing1 running')
    // A filter finds what is in a closed folder too, and gives it back closed.
    await search(page).fill('busy')
    await expect(names(page)).toHaveText(['busy'])
    await expect(folder(page, 'sales')).toBeDisabled()
    await expect(page.getByRole('button', { name: /all folders$/ })).toBeDisabled()
    await search(page).fill('')
    await expect(names(page)).toHaveText(['halted', 'fine'])
    await folder(page, 'sales').press('Enter')
    await expect(names(page)).toHaveText(['halted', 'fine', 'broken', 'busy'])
  })

  test('sum up their pipelines while closed, and open with a click anywhere on the row', async ({ page, api, server }) => {
    catalog(api)
    api.db.pipelines.push(listedPipeline({ name: 'held', folder: 'late' }))
    api.db.schedules.push({ ...api.db.schedules[0], pipeline_name: 'held', schedule_name: 'only', paused: true })
    const went = (name: string, runs: number, completed: number, jobs: number[]) =>
      pipelineHistory(name, { runs, runs_by_state: { completed }, success_rate: completed / runs, daily_jobs: jobs.map((n, d) => ({ day: ago(60 * 24 * (jobs.length - d)).slice(0, 10), jobs: n, failures: 0 })) })
    api.db.history = history({ pipelines: [went('halted', 1, 0, [1]), went('fine', 9, 9, [2, 3])] })
    await open(page, '/pipelines', server)
    const cells = (name: string) => page.getByRole('row').filter({ has: folder(page, name) }).getByRole('cell')
    // Rated by all its runs, not by the mean of its pipelines.
    await expect(cells('crm').nth(2)).toHaveText('90%')
    await expect(cells('crm').nth(2).locator('svg')).toHaveCount(1)
    await expect(cells('crm').nth(1)).toHaveText(/^Completed\s*\d+ min ago$/)
    await expect(cells('crm').nth(3)).toHaveText(/^in .*halted$/)
    await expect(cells('sales').nth(1)).toHaveText('1 failing1 running')
    await expect(cells('sales').nth(2)).toHaveText('No finished run')
    await expect(cells('ops').nth(3)).toHaveText('On demand')
    await expect(cells('late').nth(3)).toHaveText('Paused')

    await cells('crm').nth(3).click()
    await expect(names(page)).toHaveText(['halted', 'fine'])
    await expect(cells('crm')).toHaveCount(1)
    await cells('crm').first().click()
    await expect(names(page)).toHaveCount(0)
  })

  test('say when the success of their pipelines could not be read', async ({ page, api, server }) => {
    api.db.history = history()
    api.fail('GET', /^\/analytics\/pipelines$/, 503, { detail: 'ClickHouse did not answer' })
    const answer = server.hold('GET', /^\/analytics\/pipelines$/)
    await open(page, '/pipelines', server)
    const success = page.getByRole('row').filter({ has: folder(page, 'sales') }).getByRole('cell').nth(2)
    await expect(success).toHaveText('…')
    answer()
    await expect(success).toHaveText('Not read')
  })

  test('all of them open and close at once', async ({ page, api, server }) => {
    catalog(api)
    await open(page, '/pipelines', server)
    const all = page.getByRole('button', { name: 'Open all folders' })
    await all.hover()
    await expect(page.locator('[data-slot="tooltip-content"]')).toHaveText('Open all folders')
    await all.click()
    await expect(names(page)).toHaveCount(5)
    await page.getByRole('button', { name: 'Close all folders' }).click()
    await expect(names(page)).toHaveCount(0)
  })

  for (const [kept, why] of [['{broken', 'no JSON'], ['{"a":1}', 'no list'], ['[7,"ops"]', 'other values in it']] as const)
    test(`what the browser kept is read with care: ${why}`, async ({ page, api, server }) => {
      catalog(api)
      await page.addInitScript((v) => localStorage.setItem('reflowfy.pipelines.open-folders', v), kept)
      await open(page, '/pipelines', server)
      await expect(folder(page, 'sales')).toHaveAttribute('aria-expanded', 'false')
      await expect(names(page)).toHaveText(why === 'other values in it' ? ['fresh'] : [])
    })

  test('open also where the browser keeps nothing', async ({ page, api, server }) => {
    catalog(api)
    await page.addInitScript(() => {
      Storage.prototype.setItem = () => {
        throw new DOMException('full', 'QuotaExceededError')
      }
    })
    await open(page, '/pipelines', server)
    await folder(page, 'sales').click()
    await expect(names(page)).toHaveText(['broken', 'busy'])
  })
})

test('each end of a pipeline has the icon of its product, or of its kind, named when pointed at', async ({ page, api, server }) => {
  const sql = (connection_url: string) => ({ type: 'SqlSource', config: { connection_url } })
  // [source, its name, its icon]
  const sources: [{ type: string; config: Record<string, unknown> } | null, string, string][] = [
    [{ type: 'ElasticSource', config: {} }, 'Elasticsearch', '[data-product=elasticsearch]'],
    [{ type: 'S3Source', config: {} }, 'S3', '[data-product=s3]'],
    [sql('postgresql+psycopg2://app:***@db/shop'), 'PostgreSQL', '[data-product=postgresql]'],
    [sql('mysql+pymysql://app:***@db/shop'), 'MySQL', '[data-product=mysql]'],
    [sql('mariadb://db/shop'), 'MariaDB', '[data-product=mariadb]'],
    [sql('oracle+oracledb://db/shop'), 'Oracle', '[data-product=oracle]'],
    [sql('mssql+pyodbc://db/shop'), 'SQL Server', '[data-product=sqlserver]'],
    [sql('sqlite:///shop.db'), 'SQLite', '[data-product=sqlite]'],
    [sql('snowflake://db/shop'), 'Snowflake', '[data-product=snowflake]'],
    [sql('clickhouse+http://db/shop'), 'ClickHouse', '[data-product=clickhouse]'],
    [sql('duckdb:///shop.db'), 'DuckDB', '[data-product=duckdb]'],
    // A database without an icon of its own, and one whose URL is a credential as a whole.
    [sql('trino://db/shop'), 'SQL database', '.lucide-database'],
    [sql('***'), 'SQL database', '.lucide-database'],
    [{ type: 'IDBasedAPISource', config: {} }, 'HTTP API', '.lucide-globe'],
    [{ type: 'pushed records', config: {} }, 'Pushed records', '.lucide-inbox'],
    [{ type: 'LegacyFeed', config: {} }, 'LegacyFeed', '.lucide-plug'],
    [null, 'Set when the run plans', '.lucide-plug'],
  ]
  const destinations: [string | null, string, string][] = [
    ['KafkaDestination', 'Kafka', '[data-product=kafka]'],
    ['RabbitMQDestination', 'RabbitMQ', '[data-product=rabbitmq]'],
    ['IBMMQDestination', 'IBM MQ', '.lucide-queue'],
    ['ActiveMQDestination', 'ActiveMQDestination', '.lucide-queue'],
    ['PipelineDestination', 'Another pipeline', '.lucide-workflow'],
    ['ConsoleDestination', 'Console', '.lucide-square-terminal, .lucide-terminal'],
    ['FanOut', 'Several destinations', '.lucide-boxes'],
    ['KafkaDestination, S3Destination', 'Several destinations: Kafka, S3', '.lucide-boxes'],
    [null, 'Chosen per job', '.lucide-plug'],
  ]
  api.db.pipelines = sources.map(([source], i) => {
    const type = destinations[i % destinations.length][0]
    return listedPipeline({ name: `p${i}`, source, destination: type === null ? null : { type } })
  })
  await openPipelines(page, server)
  for (const [i, [, name, icon]] of sources.entries()) {
    const ends = row(page, `p${i}`).getByRole('img')
    await expect(ends.first()).toHaveAccessibleName(name)
    await expect(ends.first().locator(`svg:is(${icon})`)).toHaveCount(1)
    const [, to, toIcon] = destinations[i % destinations.length]
    await expect(ends.last()).toHaveAccessibleName(to)
    await expect(ends.last().locator(`svg:is(${toIcon})`)).toHaveCount(1)
  }
  await expect(page.locator('[data-slot="tooltip-content"]')).toHaveCount(0)
  await row(page, 'p0').getByRole('img', { name: 'Elasticsearch' }).hover()
  await expect(page.locator('[data-slot="tooltip-content"]')).toHaveText('Elasticsearch')
})

test('no cell runs into the next one, on a small screen or a zoomed page', async ({ page, api, server }) => {
  const [long, busy] = ['warehouse_orders_eu_west_to_salesforce_accounts_nightly_full_refresh_v2_production', 'busy']
  api.db.pipelines = [long, busy].map((name) => listedPipeline({ name }))
  const schedule = { ...api.db.schedules[0], next_run_at: ago(-60 * 23) }
  api.db.schedules = [long, busy].flatMap((pipeline_name) => [
    { ...schedule, pipeline_name, schedule_name: 'eu', cron_expression: pipeline_name === long ? '0,5,10,15,20,25,30,35,40,45,50,55 6 * * *' : '0 6 28 * *' },
    { ...schedule, pipeline_name, schedule_name: 'us', paused: true },
  ])
  api.db.executions = [
    execution({ execution_id: 'e-1', pipeline_name: long, state: 'completed', jobs_failed: 1200, created_at: ago(175), completed_at: ago(170) }),
    execution({ execution_id: 'e-2', pipeline_name: busy, state: 'cancelled', created_at: ago(119), completed_at: ago(118) }),
    ...Array.from({ length: 12 }, (_, i) => execution({ execution_id: `e-open-${i}`, pipeline_name: busy, created_at: ago(200 + i) })),
  ]
  api.db.history = history({ pipelines: [long, busy].map((name) => pipelineHistory(name, { daily_jobs: [1, 0].map((d) => ({ day: ago(60 * 24 * d), jobs: d, failures: 0 })) })) })
  await openPipelines(page, server)
  await expect(row(page, busy)).toContainText('12 older runs open')
  await expect(page.locator('.pipeline-row td:nth-child(4) svg')).toHaveCount(2)
  const over = () =>
    page.locator('.pipeline-row td').evaluateAll((cells) =>
      cells.flatMap((cell) =>
        [...cell.querySelectorAll('*')]
          .filter((e) => e.getBoundingClientRect().right > cell.getBoundingClientRect().right + 0.5)
          .map((e) => e.textContent),
      ),
    )
  for (const width of [960, 1152, 1280, 1366, 1440, 1536, 1920]) {
    await page.setViewportSize({ width, height: 800 })
    expect(await over(), `${width} pixels wide`).toEqual([])
  }
})

test('counts from the time of the server, whatever the clock of the computer says', async ({ page, api, server }) => {
  api.ahead = 10 * 60_000
  api.db.executions = [execution({ execution_id: 'e-1', state: 'completed', created_at: ago(20), completed_at: ago(19) })]
  api.db.schedules[0].next_run_at = ago(-60.5)
  await openPipelines(page, server)
  await expect(row(page, 'orders_sync')).toContainText('30 min ago')
  await expect(row(page, 'orders_sync')).toContainText('in 50 min')
  await row(page, 'orders_sync').getByRole('cell').nth(1).click()
  const facts = page.locator('.pipeline-facts')
  await expect(facts).toContainText('30 min ago')
  await expect(facts).toContainText('in 50 min')
})

test('a pipeline without a run route cannot be run from the list', async ({ page, api, server }) => {
  api.db.pipelines[0].run_path = null
  await openPipelines(page, server)
  await expect(row(page, 'orders_sync')).toContainText('No run route')
  await expect(page.getByTitle(/^The API cannot run orders_sync: one of its parameters has a name/)).toBeVisible()
  await expect(page.getByRole('link', { name: 'Run orders_sync' })).toHaveCount(0)
  await expect(page.getByRole('link', { name: 'Run enrich_users' })).toBeVisible()
})

test('says what of the project did not load', async ({ page, api, server }) => {
  api.db.problems = ["pipelines/broken.py: ModuleNotFoundError: No module named 'pandaz'", 'pipelines/b.py: two pipelines are named orders']
  await open(page, '/pipelines', server)
  const alert = page.getByRole('alert')
  await expect(alert).toContainText('2 problems in the project’s files. What does not load cannot run.')
  await expect(alert.getByRole('listitem')).toHaveText(api.db.problems)
  api.db.problems = api.db.problems.slice(0, 1)
  await page.reload()
  await expect(alert).toContainText('One problem in the project’s files.')
  await search(page).fill('broken')
  await expect(page.getByText('One that did not load is not listed: see the errors above.')).toBeVisible()
})

test('a project without pipelines has nothing to list', async ({ page, api, server }) => {
  api.db.pipelines = []
  await open(page, '/pipelines', server)
  await expect(page.getByText('0 in 0 folders')).toBeVisible()
  await expect(page.getByRole('table')).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Close all folders' })).toBeDisabled()
})

test('a new pipeline is listed without a reload', async ({ page, api, server }) => {
  await page.clock.install()
  await openPipelines(page, server)
  await expect(row(page, 'orders_sync')).toBeVisible()
  api.db.pipelines.push(listedPipeline({ name: 'just_deployed' }))
  await page.clock.runFor(16_000)
  await expect(row(page, 'just_deployed')).toContainText('Never run')
})

test.describe('The last run', () => {
  test('is found behind more runs than the console reads at once', async ({ page, api, server }) => {
    api.db.executions = [
      ...Array.from({ length: 230 }, (_, i) => execution({ execution_id: `e-busy-${i}`, state: 'completed', created_at: ago(i / 10) })),
      execution({ execution_id: 'e-daily', pipeline_name: 'enrich_users', state: 'failed', created_at: ago(600) }),
    ]
    await openPipelines(page, server)
    await expect(row(page, 'enrich_users')).toContainText('Failed')
  })

  test('says that an older run is still open beside a newer one', async ({ page, api, server }) => {
    api.db.executions = [
      execution({ execution_id: 'e-long-1', created_at: ago(20) }),
      execution({ execution_id: 'e-long-2', created_at: ago(25), state: 'paused' }),
      execution({ execution_id: 'e-short', state: 'completed', created_at: ago(2), completed_at: ago(1) }),
    ]
    await openPipelines(page, server)
    await expect(row(page, 'orders_sync')).toContainText('2 older runs open')
    await state(page, /^Running/).click()
    await expect(names(page)).toHaveText(['orders_sync'])
  })

  test('is not said to be none until every store answered, and is read again after a failure', async ({ page, api, server }) => {
    await page.clock.install()
    api.db.executions = api.db.executions.filter((e) => e.pipeline_name !== 'enrich_users')
    // Only the read of each pipeline's last run: the list of runs has the same path.
    let answer = () => {}
    const held = new Promise<void>((r) => (answer = r))
    await page.route(/latest=true/, async (route) => {
      await held
      await route.fulfill({ status: 502, contentType: 'application/json', body: '{"detail":"The manager is unavailable"}' })
    })
    await openPipelines(page, server)
    await expect(row(page, 'enrich_users')).toContainText('…')
    await expect(row(page, 'orders_sync')).toContainText('Running')
    await expect(state(page, /^Never run/)).toHaveText('Never run')
    answer()
    await expect(page.getByRole('alert')).toHaveText('Some last runs could not be read: The manager is unavailable')
    await expect(row(page, 'enrich_users')).toContainText('Not read')
    await page.unroute(/latest=true/)
    await page.clock.runFor(16_000)
    await expect(row(page, 'enrich_users')).toContainText('Never run')
    await expect(page.getByRole('alert')).toHaveCount(0)
  })
})

test('asks for the last runs one read at a time, so an older answer never replaces a newer', async ({ page, api, server }) => {
  await page.clock.install()
  let release = () => {}
  const held = new Promise<void>((r) => (release = r))
  let asked = 0
  await page.route(/\/executions\?.*latest=true/, async (route) => {
    asked += 1
    const answer = await route.fetch()
    await held
    await route.fulfill({ response: answer })
  })
  const of = (state: 'failed' | 'completed') => execution({ execution_id: 'e-daily', pipeline_name: 'enrich_users', state, created_at: ago(600), completed_at: ago(590) })
  const busy = Array.from({ length: 230 }, (_, i) => execution({ execution_id: `e-busy-${i}`, state: 'completed', created_at: ago(i / 10), completed_at: ago(i / 10) }))
  api.db.executions = [...busy, of('failed')]
  await openPipelines(page, server)
  await expect.poll(() => asked).toBe(1)
  await page.clock.runFor(31_000)
  expect(asked).toBe(1)
  release()
  await expect(row(page, 'enrich_users')).toContainText('Failed')
  api.db.executions = [...busy, of('completed')]
  await page.clock.runFor(16_000)
  await expect(row(page, 'enrich_users')).toContainText('Completed')
  expect(asked).toBe(2)
})

test.describe('With history', () => {
  test('shows how the runs of each went over 7 days', async ({ page, api, server }) => {
    api.db.pipelines.push(listedPipeline({ name: 'plain' }))
    const day = (d: number) => ago(60 * 24 * d)
    api.db.history = history({
      pipelines: [
        pipelineHistory('orders_sync', { runs: 1000, runs_by_state: { completed: 999, failed: 1 }, success_rate: 0.9996, daily_jobs: [2, 1, 0].map((d) => ({ day: day(d), jobs: d + 1, failures: 0 })) }),
        // Jobs of a run that still goes on: no finished run to rate.
        pipelineHistory('enrich_users', { runs: 0, runs_by_state: {}, success_rate: null }),
        pipelineHistory('plain', { runs: 2, runs_by_state: { cancelled: 2 }, success_rate: 0 }),
      ],
    })
    await openPipelines(page, server)
    await expect(page.getByRole('columnheader', { name: 'Runs succeeded, 7 days' })).toBeVisible()
    // Rounded down: 100% would say that no run failed.
    await expect(page.getByTitle('999 of 1,000 runs completed')).toHaveText('99.9%')
    await expect(row(page, 'orders_sync').locator('td').nth(3).locator('svg')).toHaveCount(1)
    await expect(page.getByTitle('0 of 2 runs completed')).toHaveText('0%')
    await expect(row(page, 'enrich_users')).toContainText('No finished run')
  })

  test('takes the last run from it once Postgres has purged that', async ({ page, api, server }) => {
    api.db.pipelines.push(listedPipeline({ name: 'plain' }))
    // Postgres keeps a failed run longer than those that went well after it.
    api.db.executions = [execution({ execution_id: 'e-old', state: 'failed', jobs_failed: 2, created_at: ago(60 * 24 * 5), completed_at: ago(60 * 24 * 5 - 1) })]
    api.db.history = history({
      pipelines: [
        pipelineHistory('orders_sync', { last_run_at: ago(60 * 24 * 2), last_state: 'completed' }),
        pipelineHistory('enrich_users', { last_run_at: ago(60 * 24 * 3), last_state: 'failed' }),
      ],
    })
    await openPipelines(page, server)
    await expect(row(page, 'enrich_users')).toContainText(/Failed\s*3 d ago/)
    await expect(row(page, 'orders_sync')).toContainText(/Completed\s*2 d ago/)
    // The history answers for 30 days, so no more is said.
    await expect(row(page, 'plain')).toContainText('No run in 30 days')
    await expect(state(page, /^No runs/)).toHaveAttribute('title', 'No run in 30 days')
    await state(page, /^No runs/).click()
    await expect(names(page)).toHaveText(['plain'])
  })

  test('asks for a day where the deployment keeps no more', async ({ page, api, server }) => {
    api.db.history = history()
    api.db.history.status.max_range_days = 1
    await openPipelines(page, server)
    await expect(page.getByRole('columnheader', { name: 'Runs succeeded, 24 h' })).toBeVisible()
    await expect(page.getByTitle('2 of 3 runs completed').first()).toHaveText('66.6%')
  })

  test('says while the rates are read, and when they cannot be', async ({ page, api, server }) => {
    api.db.history = history()
    api.fail('GET', /^\/analytics\/pipelines$/, 503, { detail: 'ClickHouse did not answer' })
    const answer = server.hold('GET', /^\/analytics\/pipelines$/)
    await openPipelines(page, server)
    await expect(row(page, 'orders_sync').getByRole('cell').nth(3)).toHaveText('…')
    answer()
    await expect(page.getByRole('alert').filter({ hasText: 'Success rates' })).toHaveText('Success rates could not be read: ClickHouse did not answer')
    await expect(row(page, 'orders_sync').getByRole('cell').nth(3)).toHaveText('Not read')
    // No pipeline is without a last run here, so nothing is said of those.
    await expect(page.getByRole('alert')).toHaveCount(1)
  })

  test('says the same in the list and in the panel opened over it', async ({ page, api, server }) => {
    await page.clock.install()
    const went = (runs: number, completed: number) => {
      api.db.history = history({ pipelines: [pipelineHistory('orders_sync', { runs, runs_by_state: { completed, failed: runs - completed }, success_rate: completed / runs })] })
    }
    went(40, 18)
    await openPipelines(page, server)
    const listed = page.locator('.pipeline-row', { hasText: 'orders_sync' }).getByTitle(/ runs completed$/)
    const fact = page.locator('.pipeline-facts > div').filter({ hasText: 'Runs succeeded, 7 days' })
    await expect(listed).toHaveText('45%')
    went(30, 18)
    await page.clock.runFor(14_000)
    await row(page, 'orders_sync').getByRole('link', { name: 'orders_sync', exact: true }).click()
    await expect(page.locator('.pipeline-facts')).toBeVisible()
    await expect(fact).toContainText('45%40 runs')
    await expect(listed).toHaveText('45%')
    await page.clock.runFor(17_000)
    await expect(fact).toContainText('60%30 runs')
    await expect(listed).toHaveText('60%')
  })

  test('keeps the rates it has when a later read fails', async ({ page, api, server }) => {
    await page.clock.install()
    api.db.history = history({ pipelines: [pipelineHistory('orders_sync', { success_rate: 0.5 })] })
    await openPipelines(page, server)
    await expect(row(page, 'orders_sync')).toContainText('50%')
    api.fail('GET', /^\/analytics\/pipelines$/, 503, { detail: 'ClickHouse did not answer' })
    await page.clock.runFor(31_000)
    await expect(page.getByRole('alert')).toHaveText('Success rates could not be read again: ClickHouse did not answer')
    await expect(row(page, 'orders_sync')).toContainText('50%')
  })
})
