// A run Postgres no longer holds: the same panel, read from the history in ClickHouse.
import type { Locator, Page } from '@playwright/test'
import { ago, history, historyAttempt, historyJob, historyStatus, purgedRun, type FakeApi, type History } from '../../fake/api'
import { expect, open, pick, test } from '../fixtures'
import type { Served } from '../server'

const RUN = 'e-hist-1'
type Past = History['runs'][string]

const run = (page: Page) => page.getByRole('dialog').first()
const job = (page: Page, name: string) => page.getByRole('dialog', { name: `Job ${name}` })
const jobs = (page: Page) => run(page).getByRole('region', { name: 'Jobs' })
const rows = (page: Page) => jobs(page).getByRole('row')
const attempts = (page: Page, name: string) => job(page, name).getByRole('group', { name: 'Attempts of this job' }).getByRole('button')
const said = (at: Locator, term: string) => at.locator('dt', { hasText: new RegExp(`^${term}$`) }).locator('xpath=following-sibling::dd[1]')
const fact = (page: Page, name: string) => run(page).locator('.pipeline-facts > div').filter({ hasText: new RegExp(`^${name}`) })

/** The history holds this run, with what `change` makes of it. */
function purge(api: FakeApi, change: (past: Past) => void = () => {}, over: Partial<History> = {}) {
  const past = purgedRun(RUN)
  change(past)
  api.db.history = history({ runs: { [RUN]: past }, ...over })
}

async function show(page: Page, server: Served, spot = '') {
  await open(page, `/executions?run=${RUN}${spot}`, server)
  // Behind the panel of a job, the run's is hidden from the reader too.
  await expect(page.getByRole('tab', { name: 'Overview', includeHidden: true })).toBeVisible()
}

test('a purged run opens from the history, without the actions that need its rows', async ({ page, api, server }) => {
  purge(api)
  await show(page, server)
  const panel = run(page)
  await expect(panel).toContainText('Shown from history. Postgres no longer holds this run, so it cannot be retried or changed.')
  await expect(panel).toContainText(/synced \d+ s ago/)
  await expect(panel.getByRole('button', { name: /retry|cancel|pause/i })).toHaveCount(0)
  await expect(panel).toContainText('1 of 30 jobs failed')
  await expect(jobs(page)).toContainText('30 in all')
  await expect(said(jobs(page), 'Failed attempts')).toHaveText('2, retried ones too')
  await expect(said(jobs(page), 'A job took')).toHaveText('420 ms (median) · p99 2s · longest 2s')
  await expect(said(jobs(page), 'Skipped records')).toHaveText('7')
  await expect(fact(page, 'Started')).toContainText('3 d ago')
  await expect(fact(page, 'Took')).toContainText('2m 00s')
  await expect(fact(page, 'Took')).toContainText('distributed')
  await expect(fact(page, 'Records in')).toContainText('1,500')
  await expect(said(panel, 'Trigger')).toHaveText('Schedule')
  await said(panel, 'Pipeline').getByRole('link', { name: 'orders_sync' }).click()
  await expect(page).toHaveURL(/#\/pipelines\/orders_sync/)
})

test('an outcome in the overview opens the jobs that ended so', async ({ page, api, server }) => {
  purge(api, (p) => {
    p.jobs[1] = historyJob({ job_id: 'j-hist-01', outcome: 'skipped', skip_reason: 'nothing new', records_output: 0 })
    p.detail.jobs_by_outcome = { completed: 28, failed: 1, skipped: 1 }
  })
  await show(page, server)
  const outcomes = run(page).getByRole('list', { name: 'Jobs by outcome' })
  await expect(outcomes.getByRole('listitem')).toHaveText(['completed 28', 'failed 1', 'skipped 1'])
  await outcomes.getByRole('button', { name: /skipped/ }).click()
  await expect(run(page).getByRole('tab', { name: 'Jobs 30' })).toHaveAttribute('aria-selected', 'true')
  await expect(jobs(page).getByRole('combobox', { name: 'Outcome' })).toContainText('skipped')
  await expect(rows(page)).toHaveCount(2)
  await expect(rows(page).nth(1)).toContainText('nothing new')
})

test('the jobs are read a page at a time, and the outcome filter begins at the first page', async ({ page, api, server }) => {
  purge(api)
  await show(page, server)
  await run(page).getByRole('button', { name: 'See jobs' }).click()
  const newer = jobs(page).getByRole('button', { name: 'Newer' })
  const older = jobs(page).getByRole('button', { name: 'Older' })
  await expect(rows(page)).toHaveCount(26)
  await expect(newer).toBeDisabled()
  const failed = rows(page).nth(1)
  await expect(failed).toContainText('retry 1')
  await expect(failed).toContainText('DestinationErrorHTTP 503 Service Unavailable')
  await expect(rows(page).nth(2).getByRole('cell').last()).toHaveText('—')

  await older.click()
  await expect(rows(page)).toHaveCount(6)
  await expect(older).toBeDisabled()
  await newer.click()
  await expect(rows(page)).toHaveCount(26)
  await expect(newer).toBeDisabled()

  await older.click()
  await expect(rows(page)).toHaveCount(6)
  const outcome = jobs(page).getByRole('combobox', { name: 'Outcome' })
  await pick(page, outcome, 'failed')
  await expect(rows(page)).toHaveCount(2)
  await expect(newer).toBeDisabled()
  await expect(page).toHaveURL(/jstate=failed/)
  expect(api.sent('GET', /\/jobs$/).at(-1)?.query).toEqual({ outcome: 'failed', limit: '25' })

  await pick(page, outcome, 'cancelled')
  await expect(jobs(page)).toContainText('No cancelled job in the history of this run.')
  await pick(page, outcome, 'Every outcome')
  await expect(rows(page)).toHaveCount(26)
  await expect(page).not.toHaveURL(/jstate=/)
})

test('a run whose jobs are not in the history says so', async ({ page, api, server }) => {
  purge(api, (p) => { p.jobs = [] })
  await show(page, server, '&view=jobs')
  await expect(jobs(page)).toContainText('No job in the history of this run.')
  await run(page).getByRole('tab', { name: 'Overview' }).click()
  await expect(run(page)).toContainText('Shown from history.')
})

test('a run that planned no job is told apart from one that did its work', async ({ page, api, server }) => {
  purge(api, (p) => {
    p.jobs = []
    p.detail = {
      execution: { ...p.detail.execution, state: 'completed', total_jobs: 0, records_in: null, records_out: null, records_skipped: null, error_message: null, triggered_by: 'run_pipeline' },
      jobs_by_outcome: {}, failures: 0, durations: { min_ms: null, p50_ms: null, p90_ms: null, p99_ms: null, max_ms: null }, slowest_jobs: [],
    }
  })
  await show(page, server)
  await expect(run(page)).toContainText('This run has no jobs. The source had nothing to process for these parameters, so nothing was sent. If you expected data')
  await expect(jobs(page)).toContainText('none created')
  await expect(said(jobs(page), 'A job took')).toHaveText('No job finished')
  await expect(jobs(page)).not.toContainText('Slowest job')
  await expect(jobs(page)).not.toContainText('Skipped records')
  await expect(run(page).getByRole('tab', { name: 'Jobs', exact: true })).toBeVisible()
  await expect(fact(page, 'Records in')).toContainText('0')
  await expect(said(run(page), 'Trigger')).toHaveText('Chained by a hook')
})

test('a run whose planning failed counts the jobs it had, and names no cancelled one as the slowest', async ({ page, api, server }) => {
  purge(api, (p) => {
    p.jobs = [historyJob({ job_id: 'j-hist-00', outcome: 'cancelled', records_output: 0, duration_ms: 0 })]
    p.detail = {
      execution: { ...p.detail.execution, total_jobs: 0, started_at: null, completed_at: null, mode: null, triggered_by: null, error_message: 'SourceError: refused' },
      jobs_by_outcome: { cancelled: 1200 }, failures: 0, durations: { min_ms: 0, p50_ms: 0, p90_ms: 0, p99_ms: null, max_ms: null },
      slowest_jobs: [{ job_id: 'j-hist-00', outcome: 'cancelled', duration_ms: 0, records_output: 0, completed_at: `${ago(9)}Z` }],
    }
  })
  await show(page, server)
  await expect(jobs(page)).toContainText('1,200 in all')
  await expect(run(page).getByRole('tab', { name: 'Jobs 1,200' })).toBeVisible()
  await expect(jobs(page)).not.toContainText('Slowest job')
  await expect(run(page)).toContainText('SourceError: refused')
  // It never started: the time it was asked for stands in.
  await expect(fact(page, 'Started')).toContainText('3 d ago')
  await expect(fact(page, 'Took')).toContainText('—')
  await expect(said(run(page), 'Trigger')).toHaveText('Manual / API')
})

test('a run copied before its total was known counts the jobs it finished', async ({ page, api, server }) => {
  purge(api, (p) => {
    delete p.detail.execution.total_jobs
  })
  await show(page, server)
  await expect(jobs(page)).toContainText('30 in all')
})

test('a job of a purged run shows every finished attempt it had', async ({ page, api, server }) => {
  const step = { index: 0, name: 'stamp', mode: 'per_record', concurrency: 8, duration_ms: 40, records_in: 50, records_out: 47, records_skipped: 3, skip_reasons: { 'no email': 2, 'test user': 1 } }
  const big = 2n ** 53n + 1n
  purge(api, undefined, {
    attempts: {
      'j-hist-07': [
        historyAttempt({
          job_id: 'j-hist-07', attempts: 1, records_output: 47, records_skipped: 3, started_pipelines: { enrich_users: 2, orders_api: 1 }, duration_ms: 2000,
          steps: [step, { ...step, index: 1, name: 'check', records_in: 47, records_out: 45, skip_reasons: { 'no email': 2 } }], order_number: big,
        }),
        historyAttempt({
          job_id: 'j-hist-07', outcome: 'failed', error_type: 'DestinationError', error_message: 'HTTP 503 Service Unavailable', error_traceback: 'Traceback (most recent call last):\n  send()', records_output: 0, retry_count: 1,
          error_history: [{ type: 'TimeoutError', message: 'read timed out', at: null, trace_id: null }, { type: 'DestinationError', message: 'HTTP 503 Service Unavailable', at: `${ago(4000)}Z`, trace_id: null }],
        }),
      ],
    },
  })
  await show(page, server)
  await said(jobs(page), 'Slowest job').getByRole('link').click()
  const drawer = job(page, 'j-hist-0')
  await expect(drawer).toContainText('orders_sync · from history')
  await expect(attempts(page, 'j-hist-0')).toHaveText([/^Attempt 3, last/, /^Attempt 2/, /^Attempt 1/])
  await expect(drawer).toContainText('50 fetched · 3 skipped · 47 sent')
  const stamp = drawer.getByRole('listitem').filter({ has: page.getByRole('button', { name: /^stamp/ }) })
  await stamp.getByRole('button').click()
  await expect(said(stamp, 'Skipped 2')).toHaveText('no email')
  await expect(said(drawer, 'enrich_users')).toHaveText('2 runs')
  await expect(said(drawer, 'orders_api')).toHaveText('1 run')

  // The history keeps neither the message nor the batch; what it does keep is shown as written.
  await expect(drawer.getByText('Job message')).toHaveCount(0)
  await drawer.getByText('Job details').click()
  await expect(said(drawer, 'Claims')).toHaveText('1')
  await expect(drawer.locator('dt', { hasText: 'Batch' })).toHaveCount(0)
  await drawer.getByText('History row').click()
  await expect(drawer).toContainText('this attempt as the run history keeps it')
  await expect(drawer).toContainText('"order_number": 9007199254740993')

  await attempts(page, 'j-hist-0').nth(1).click()
  await expect(drawer.locator('[data-slot=alert]')).toContainText('HTTP 503 Service Unavailable')
  await expect(drawer).toContainText('Retried as attempt 3.')
  await attempts(page, 'j-hist-0').nth(2).click()
  await expect(drawer.locator('[data-slot=alert]')).toContainText('read timed out')
  await expect(drawer).toContainText('Retried as attempt 2.')
})

test('a dropped job reads as completed, with the reason it was dropped for', async ({ page, api, server }) => {
  purge(api, undefined, { attempts: { 'j-hist-01': [historyAttempt({ job_id: 'j-hist-01', outcome: 'skipped', skip_reason: 'nothing new', records_input: 0, records_output: 0, destination_type: null })] } })
  await show(page, server, '&view=jobs')
  await jobs(page).getByRole('row').nth(2).getByRole('cell').nth(3).click()
  const drawer = job(page, 'j-hist-0')
  await expect(drawer.locator('.job-outcome')).toContainText('nothing new')
  await page.keyboard.press('Escape')
  await expect(drawer).toHaveCount(0)
  await expect(page).not.toHaveURL(/[?&]job=/)
  await expect(rows(page)).toHaveCount(26)
})

test('the kept trace of a purged job is drawn', async ({ page, api, server }) => {
  const trace_id = 'c'.repeat(32)
  purge(api, undefined, {
    status: historyStatus({ telemetry: true }),
    attempts: { 'j-hist-00': [historyAttempt({ job_id: 'j-hist-00', trace_id, trace_kept: true })] },
    traces: { 'j-hist-00': { available: true, trace_id, traces: [{ trace_id, error_type: null }], truncated: false, spans: [
      { span_id: 'r', parent_span_id: null, name: 'process_job', service: 'worker', started_at: `${ago(4000)}Z`, offset_ms: 0, duration_ms: 100, failed: false, attributes: {}, events: [] },
      { span_id: 'f', parent_span_id: 'r', name: 'source.fetch', service: 'worker', started_at: `${ago(4000)}Z`, offset_ms: 0, duration_ms: 60, failed: false, attributes: { source: 'SqlSource', records_out: '50' }, events: [] },
    ] } },
  })
  await show(page, server, '&view=jobs')
  await jobs(page).getByRole('button', { name: 'Open job j-hist-0' }).first().click()
  await expect(job(page, 'j-hist-0').getByRole('button', { name: /^Fetch from SQL/ })).toContainText('60 ms')
})

test('a job the history does not hold says so, and closes', async ({ page, api, server }) => {
  purge(api)
  await show(page, server, '&view=jobs&job=j-nowhere')
  const drawer = job(page, 'j-nowher')
  await expect(drawer).toContainText('The job could not be read')
  await expect(drawer).toContainText('Job not in the history')
  await expect(drawer.getByRole('button', { name: 'View logs' })).toHaveCount(0)
  await drawer.getByRole('button', { name: 'Close' }).click()
  await expect(drawer).toHaveCount(0)
  await expect(rows(page)).toHaveCount(26)
})

test('ClickHouse not answering is told of the jobs, and of one job, apart', async ({ page, api, server }) => {
  purge(api)
  api.fail('GET', /^\/analytics\/executions\/e-hist-1\/jobs$/, 503, { detail: 'ClickHouse did not answer' })
  api.fail('GET', /^\/analytics\/jobs\/j-hist-00$/, 503, { detail: 'ClickHouse is not reachable' })
  await show(page, server, '&view=jobs')
  await expect(jobs(page)).toContainText('The jobs could not be read')
  await expect(jobs(page)).toContainText('ClickHouse did not answer')
  await expect(jobs(page).getByRole('button', { name: 'Older' })).toBeDisabled()
  await open(page, `/executions?run=${RUN}&view=jobs&job=j-hist-00`, server)
  await expect(job(page, 'j-hist-0')).toContainText('ClickHouse is not reachable')
})

test('while the history answers, the panel says it is loading', async ({ page, api, server }) => {
  purge(api, undefined, { attempts: { 'j-hist-00': [historyAttempt({ job_id: 'j-hist-00' })] } })
  const jobsCome = server.hold('GET', /^\/analytics\/executions\/e-hist-1\/jobs$/)
  await show(page, server, '&view=jobs')
  await expect(jobs(page).getByLabel('Loading')).toBeVisible()
  jobsCome()
  await expect(rows(page)).toHaveCount(26)

  const jobComes = server.hold('GET', /^\/analytics\/jobs\/j-hist-00$/)
  await jobs(page).getByRole('button', { name: 'Open job j-hist-0' }).first().click()
  const drawer = job(page, 'j-hist-0')
  await expect(drawer.getByLabel('Loading')).toBeVisible()
  // An answer that comes after the panel was closed changes nothing.
  await page.keyboard.press('Escape')
  await expect(drawer).toHaveCount(0)
  const answered = page.waitForResponse(/\/analytics\/jobs\/j-hist-00/)
  jobComes()
  await answered
  await expect(drawer).toHaveCount(0)
  await jobs(page).getByRole('button', { name: 'Open job j-hist-0' }).first().click()
  await expect(drawer.getByRole('heading', { name: 'Steps' })).toBeVisible()
})

test('the logs of a purged run and of its job open in Kibana, over the time they ran', async ({ page, api, server }) => {
  purge(api, undefined, { attempts: { 'j-hist-00': [historyAttempt({ job_id: 'j-hist-00' })] } })
  api.db.config!.kibana_url = 'https://kibana.example.com'
  await show(page, server, '&view=jobs')
  const all = run(page).getByRole('link', { name: 'View logs in Kibana' })
  await expect(all).toHaveAttribute('href', /^https:\/\/kibana\.example\.com\/.*e-hist-1/)
  await jobs(page).getByRole('button', { name: 'Open job j-hist-0' }).first().click()
  await expect(job(page, 'j-hist-0').getByRole('link', { name: 'View logs' })).toHaveAttribute('href', /e-hist-1.*j-hist-00/)
})

test('a run that no store holds says where it was looked for', async ({ page, api, server }) => {
  api.db.history = history()
  await open(page, '/executions?run=e-nowhere', server)
  await expect(run(page)).toContainText('No execution e-nowher')
  await expect(run(page)).toContainText('Neither Postgres nor the history holds it.')
})

test('a history that does not answer is not a run that is gone: it is asked until it does', async ({ page, api, server }) => {
  await page.clock.install()
  purge(api)
  const heal = api.fail('GET', /^\/analytics\/executions\/e-hist-1$/, 503, { detail: 'ClickHouse is not reachable' })
  await open(page, `/executions?run=${RUN}`, server)
  await expect(run(page)).toContainText('The history could not be read')
  await expect(run(page)).toContainText('ClickHouse is not reachable')
  await expect(run(page)).not.toContainText('No execution')
  heal()
  await page.clock.runFor(5_000)
  await expect(run(page)).toContainText('Shown from history.')
})

test('until it is known whether there is a history, a run is not said to be gone', async ({ page, api, server }) => {
  purge(api)
  const status = server.hold('GET', /^\/analytics\/status$/)
  const missing = page.waitForResponse(/\/executions\/e-hist-1\/stats/)
  await open(page, `/executions?run=${RUN}`, server)
  await missing
  await expect(run(page).getByLabel('Loading')).toBeVisible()
  await expect(run(page)).not.toContainText('No execution')
  status()
  await expect(run(page)).toContainText('Shown from history.')
})

test('a run is not said to be gone while the API cannot say whether there is a history', async ({ page, api, server }) => {
  await page.clock.install()
  purge(api)
  const heal = api.fail('GET', /^\/analytics\/status$/, 502, {})
  await open(page, `/executions?run=${RUN}`, server)
  await expect(run(page)).toContainText('The history could not be read')
  await expect(run(page)).not.toContainText('No execution')
  heal()
  await expect.poll(async () => (await page.clock.runFor(3_000), run(page).textContent())).toContain('Shown from history.')
})

test('a link to the errors of a run lands on its failed jobs, and any other outcome can be picked', async ({ page, api, server }) => {
  purge(api)
  await show(page, server, '&view=errors')
  await expect(run(page).getByRole('tab', { name: 'Jobs 30' })).toHaveAttribute('aria-selected', 'true')
  await expect(rows(page)).toHaveCount(2)
  await expect(rows(page).nth(1)).toContainText('HTTP 503 Service Unavailable')
  await pick(page, jobs(page).getByRole('combobox', { name: 'Outcome' }), 'Every outcome')
  await expect(rows(page)).toHaveCount(26)
})

for (const [states, shown, count] of [
  ['failed,completed', 'Every outcome', 26],
  ['dispatched', 'Every outcome', 26],
  ['failed,dispatched', 'failed', 2],
] as const) {
  test(`a link to the ${states} jobs of a run shows ${shown === 'failed' ? 'those that failed' : 'them all'}`, async ({ page, api, server }) => {
    purge(api)
    await show(page, server, `&view=jobs&jstate=${states}`)
    await expect(jobs(page).getByRole('combobox', { name: 'Outcome' })).toContainText(shown)
    await expect(rows(page)).toHaveCount(count)
    // The API refuses any other outcome than one of its own.
    expect(api.sent('GET', /^\/analytics\/executions\/.*\/jobs$/).map((c) => c.query.outcome)).toEqual([shown === 'failed' ? 'failed' : undefined])
  })
}

test('without a history a run Postgres does not hold may have been deleted, or the ID is mistyped', async ({ page, server }) => {
  await open(page, '/executions?run=e-nowhere', server)
  await expect(run(page)).toContainText('No execution e-nowher')
  await expect(run(page)).toContainText('It may have been deleted: a finished run is kept for a limited time only. Or the ID is mistyped, or belongs to another environment.')
})
