// The console against a real API: the e2e stack (`./scripts/e2e_dev.sh up`, API on :8003) with
// the pipelines of tests/e2e/test_pipelines. Each test starts its own runs, so it reads only them.
import type { Page } from '@playwright/test'
import { expect, open, openPipelines, test, titled, toast } from '../fixtures'

const API = process.env.REFLOWFY_API_URL ?? 'http://localhost:8003'
const TOKEN = process.env.REFLOWFY_API_TOKEN ?? ''

test.describe.configure({ mode: 'serial' })

// The tests' own calls take a connection each: uvicorn closes one left idle for 5 s, and a call
// sent on it at that moment failed with "socket hang up".
test.use({
  request: async ({ playwright }, provide) => {
    const request = await playwright.request.newContext({ extraHTTPHeaders: { Connection: 'close' } })
    await provide(request)
    await request.dispose()
  },
})

test.beforeAll(async ({ request }) => {
  const config = await request.get(`${API}/config`, { failOnStatusCode: false, timeout: 5_000 }).catch(() => null)
  test.skip(!config?.ok(), `no API answers at ${API}; start the e2e stack (./scripts/e2e_dev.sh up)`)
})

test.beforeEach(async ({ page }) => {
  if (TOKEN) await page.addInitScript((t) => sessionStorage.setItem('reflowfy.token', t), TOKEN)
})

const press = (page: Page, name: string | RegExp) => page.getByRole('button', { name }).click()

/** From the parameters, for a pipeline that has any, or from the last step to when and how. */
async function toOptions(page: Page) {
  const next = page.getByRole('button', { name: 'Next: when and how' })
  await next.or(page.getByRole('button', { name: 'Change: When and how' })).click()
}

/** Start `pipeline` from its run panel and open the panel of the new execution. */
async function startRun(page: Page, pipeline: string, { params, jobs, records, reason }: { params?: (page: Page) => Promise<void>; jobs?: string; records?: string; reason?: string } = {}) {
  await open(page, `/pipelines/${pipeline}/run`)
  await titled(page, `Run ${pipeline}`)
  if (params) await params(page)
  await toOptions(page)
  await press(page, 'Local')
  if (jobs) await page.getByLabel(/^Job rate limit/).fill(jobs)
  if (records) await page.getByLabel(/^Record rate limit/).fill(records)
  await press(page, 'Next: check and start')
  if (reason) await page.getByLabel(/^Reason/).fill(reason)
  await press(page, `Start ${pipeline}`)
  await expect(toast(page)).toContainText(`${pipeline} started.`)
  await page.getByRole('link', { name: 'Open the run' }).click()
  await expect(panelOf(page, pipeline).getByRole('tablist', { name: 'Execution details' })).toBeVisible()
}

const panelOf = (page: Page, pipeline: string) => page.getByRole('dialog', { name: pipeline, exact: true })
/** The top of a run's panel, where its state and trigger are. */
const header = (page: Page) => page.locator('[data-slot=sheet-content]').first()
/** The ID of the run the address names. */
const runId = (page: Page) => /[?&]run=([^&]+)/.exec(page.url())![1]

test('the rail says the data is live and names the API version', async ({ page }) => {
  await open(page, '/')
  const rail = page.getByRole('complementary', { name: 'Main' })
  await expect(rail).toContainText('Live')
  await expect(rail).toContainText(/reflowfy-api \d+\.\d+/)
  await expect(rail).not.toContainText('Mock data.')
})

test('the API itself serves a console that runs under its strict policy', async ({ page }) => {
  // The build in the wheel, from the API at /ui, not the preview server: the CSP there allows
  // nothing from elsewhere and no inline script or style, and the browser logs (the fixture
  // fails on) anything it refuses.
  const violations: string[] = []
  page.on('console', (m) => {
    if (/Content Security Policy|Refused to/i.test(m.text())) violations.push(m.text())
  })
  const answer = await page.goto(`${API}/ui/#/`)
  expect(answer?.headers()['content-security-policy']).toContain("default-src 'self'")
  await titled(page, 'Overview')
  const rail = page.getByRole('complementary', { name: 'Main' })
  await expect(rail).toContainText('Live')
  await rail.getByRole('link', { name: 'Pipelines' }).click()
  await titled(page, 'Pipelines')
  await expect(page.getByRole('link', { name: 'e2e_ui_gateway' }).first()).toBeVisible()
  expect(violations).toEqual([])
})

test('the pipelines page lists the deployment’s pipelines', async ({ page }) => {
  await openPipelines(page)
  await titled(page, 'Pipelines')
  await expect(page.getByRole('link', { name: 'e2e_ui_gateway' }).first()).toBeVisible()
  await page.getByRole('link', { name: 'e2e_ui_gateway' }).first().click()
  await titled(page, 'e2e_ui_gateway')
  await expect(page.getByRole('dialog')).toContainText('Two small jobs to a console, read back through the API')
  // The chain as the API describes it: the per-record step and the console it writes to.
  const chain = page.getByRole('region', { name: 'What a job does' })
  await expect(chain).toContainText('ui_gateway_skip_three')
  await expect(chain).toContainText('per record')
  await expect(chain).toContainText('ConsoleDestination')
})

test('a run started from the console completes with its record counts', async ({ page }) => {
  await startRun(page, 'e2e_ui_gateway')
  await expect(header(page)).toContainText('Completed', { timeout: 30_000 })
  await expect(header(page)).toContainText('Manual / API') // executions.triggered_by
  const panel = page.getByRole('tabpanel', { name: 'Overview' })
  await expect(panel).toContainText('Records in4')
  await expect(panel).toContainText('Records out3')
  await expect(panel).toContainText('1 record skipped by its steps')
  await expect(panel).toContainText(/Started(Today )?\d/) // executions.started_at, not '—'

  await page.getByRole('tab', { name: /^Jobs/ }).click()
  const jobs = page.getByRole('tabpanel', { name: /^Jobs/ })
  await expect(jobs.getByRole('row')).toHaveCount(3)
  await jobs.getByRole('row').nth(1).click()
  const drawer = page.getByRole('dialog', { name: /^Job / })
  await expect(drawer).toContainText('Job details')
  // stats.steps: the per-record step's records either side (each job holds two).
  await expect(drawer).toContainText('ui_gateway_skip_three')
  await expect(drawer).toContainText(/2( → 1)?/)
  await drawer.getByRole('button', { name: 'Close' }).click()

  await page.getByRole('tab', { name: 'Configuration' }).click()
  await expect(page.getByRole('tabpanel', { name: 'Configuration' })).toContainText('Local (in-process)')

  await open(page, '/executions?pipeline=e2e_ui_gateway')
  await expect(page.getByRole('table').getByRole('row').nth(1)).toContainText('e2e_ui_gateway')
  await expect(page.getByRole('table').getByRole('row').nth(1)).toContainText('Manual / API')
})

test('the executions list is the manager’s: its filters, and pages on its cursor', async ({ page, request }) => {
  // Enough runs of one pipeline for two pages of 15.
  const auth = TOKEN ? { Authorization: `Bearer ${TOKEN}` } : undefined
  for (let i = 0; i < 16; i++) {
    const res = await request.post(`${API}/pipelines/e2e_ui_gateway/run?mode=local`, { headers: auth, data: {} })
    expect(res.ok()).toBeTruthy()
  }
  await open(page, '/executions?pipeline=e2e_ui_gateway&state=completed')
  const rows = page.getByRole('table').getByRole('row')
  await expect(rows).toHaveCount(16, { timeout: 30_000 }) // header + 15
  await expect(page.getByRole('table').getByText('Completed', { exact: true })).toHaveCount(15)
  const last = /run=([^&]+)/.exec((await rows.nth(15).getByRole('link').first().getAttribute('href'))!)![1]
  await page.getByRole('button', { name: 'Next page' }).click()
  // The cursor is the manager's: the last run's id from Postgres, an opaque one with history on.
  await expect(page).toHaveURL(/after=[^&]+/)
  await expect(page.getByText('Page 2')).toBeVisible()
  await expect(rows.nth(1)).toContainText('e2e_ui_gateway')
  // Page 2 starts after page 1's last run: that run is not listed again.
  await expect(page.getByRole('table').locator(`a[href*="run=${last}"]`)).toHaveCount(0)
  await page.getByRole('button', { name: 'Previous page' }).click()
  await expect(page.getByText('Page 1')).toBeVisible()
})

test('a run is paused, resumed and cancelled from the console', async ({ page }) => {
  await startRun(page, 'e2e_slow_rate', { jobs: '2' })
  const pause = page.getByRole('button', { name: 'Pause' })
  await expect(pause).toBeVisible()
  await pause.click()
  await expect(toast(page)).toContainText('Paused.')
  await expect(header(page)).toContainText('Paused')

  await page.getByRole('button', { name: 'Resume' }).click()
  await expect(toast(page)).toContainText('Resumed.')
  await expect(header(page)).toContainText('Running')

  await page.getByRole('button', { name: 'Cancel', exact: true }).click()
  await page.getByRole('dialog', { name: 'Cancel this execution?' }).getByRole('button', { name: 'Cancel execution' }).click()
  await expect(page.getByText(/jobs? that had not started (was|were) cancelled/)).toBeVisible()
  await expect(header(page)).toContainText('Cancelled', { timeout: 15_000 })
})

test('a failed run shows its errors and retries them', async ({ page, request }) => {
  await startRun(page, 'error_pipeline_test')
  await expect(header(page)).toContainText('Failed', { timeout: 30_000 })
  await page.getByRole('tab', { name: /Errors/ }).click()
  const panel = page.getByRole('tabpanel', { name: /Errors/ })
  await expect(panel).toContainText('Intentional failure: error_pipeline_test transformation')

  await panel.getByRole('button', { name: /Retry these/ }).first().click()
  await page.getByRole('dialog', { name: 'Retry failed jobs' }).getByRole('button', { name: /Requeue matching jobs/ }).click()
  await expect(page.getByText(/jobs? requeued\. The execution is running again\./)).toBeVisible()
  // The panel keeps the first run's "Failed" until the next poll, so wait on the API for the
  // retry's own end: the route reopened the run before it answered.
  const id = runId(page)
  const auth = TOKEN ? { Authorization: `Bearer ${TOKEN}` } : undefined
  await expect
    .poll(async () => (await (await request.get(`${API}/executions/${id}/stats`, { headers: auth })).json()).state, { timeout: 30_000 })
    .toBe('failed')
  await expect(header(page)).toContainText('Failed', { timeout: 30_000 })

  await open(page, '/errors')
  await titled(page, 'Errors')
  // One row per error type over the last 24 h; its sample message may be another pipeline's.
  await expect(page.getByRole('row').filter({ hasText: 'error_pipeline_test' }).first()).toBeVisible()
})

test('a push run takes its records from the form', async ({ page }) => {
  await startRun(page, 'e2e_push_pipeline_test', { params: (p) => p.locator('#records').fill('[{"key": "ui_a"}, {"key": "ui_b"}]') })
  await expect(header(page)).toContainText(/Completed|Failed/, { timeout: 30_000 })
  await page.getByRole('tab', { name: 'Configuration' }).click()
  await expect(page.getByRole('tabpanel', { name: 'Configuration' })).toContainText('"count": 2')
})

test('a schedule is paused with a reason and resumed', async ({ page }) => {
  await open(page, '/schedules')
  await titled(page, 'Schedules')
  const row = page.getByRole('row', { name: /e2e_scheduled_pause_test/ }).first()
  if (await row.getByRole('button', { name: 'Resume' }).isVisible()) await row.getByRole('button', { name: 'Resume' }).click()

  await row.getByRole('button', { name: /^Pause/ }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel(/Reason/).fill('paused by the browser test')
  await dialog.getByRole('button', { name: /^Pause/ }).click()
  await expect(page.getByText('paused. Manual runs still work.')).toBeVisible()
  await expect(row).toContainText('paused by the browser test')

  await row.getByRole('button', { name: 'Resume' }).click()
  await expect(page.getByText(/resumed\. It runs at its next cron time/)).toBeVisible()
  await expect(row.getByRole('button', { name: /^Pause/ })).toBeVisible()
  // Running again, its panel lists the fire times after the next one (it fires every minute).
  await row.getByRole('button', { name: 'e2e_scheduled_pause_test' }).click()
  await expect(page.getByRole('dialog', { name: 'default', exact: true })).toContainText(/\d\d:\d\d, \d\d:\d\d/)
})

test('a run queued for later sits in the DLQ until it is cancelled', async ({ page }) => {
  await open(page, '/pipelines/e2e_ui_gateway/run')
  await toOptions(page)
  await press(page, 'Later')
  await page.getByLabel('Start at').fill('2099-01-01T09:00')
  await page.getByLabel(/^Record rate limit/).fill('600')
  await press(page, 'Next: check and start')
  await page.getByLabel(/^Reason/).fill('browser test: later')
  await press(page, 'Queue run')
  await page.getByRole('link', { name: 'Open DLQ' }).click()
  await titled(page, 'DLQ')
  const row = page.getByRole('row', { name: /1 Jan( 2099,?)? 09:00.*e2e_ui_gateway/ }).first()
  await expect(row).toContainText('600 records / min')
  await expect(row).toContainText('browser test: later')

  await row.getByRole('button', { name: 'Cancel…' }).click()
  await page.getByRole('dialog', { name: 'Cancel this queued run?' }).getByRole('button', { name: /Cancel/ }).last().click()
  await expect(page.getByText('cancelled and archived')).toBeVisible()
  await page.getByRole('tab', { name: /Archive/ }).click()
  await expect(page.getByRole('row', { name: /e2e_ui_gateway/ }).first()).toContainText(/cancel/i)
})

test('a run keeps its reason and record limit, and is sent to the DLQ again with them', async ({ page }) => {
  const reason = `browser test ${Date.now()}`
  await startRun(page, 'e2e_ui_gateway', { records: '6000', reason })
  await expect(header(page)).toContainText(reason)
  await expect(header(page)).toContainText('Completed', { timeout: 30_000 })
  await page.getByRole('tab', { name: 'Configuration' }).click()
  await expect(page.getByRole('tabpanel', { name: 'Configuration' })).toContainText('6,000 records / min')

  await page.getByRole('button', { name: 'More' }).click()
  await page.getByRole('menuitem', { name: /Send to DLQ/ }).click()
  const panel = page.getByRole('dialog', { name: 'Send to the DLQ' })
  await expect(panel.getByLabel(/^Record rate limit/)).toHaveValue('6000')
  await panel.getByLabel('Start at').fill('2099-01-02T09:00')
  await panel.getByLabel(/^Reason/).fill(`${reason} again`)
  await panel.getByRole('button', { name: 'Queue run' }).click()
  await expect(page.getByText(/e2e_ui_gateway queued for/)).toBeVisible()

  // Started from the queue, the new run has the limit and the reason it was queued with.
  await open(page, '/dlq')
  const row = page.getByRole('row').filter({ hasText: `${reason} again` })
  await expect(row).toContainText('6,000 records / min')
  await row.getByRole('button', { name: 'Run now' }).click()
  await toast(page).getByRole('link', { name: 'Open execution' }).click()
  await expect(header(page)).toContainText(`${reason} again`)
  await expect(header(page)).toContainText('DLQ')
  await page.getByRole('tab', { name: 'Configuration' }).click()
  await expect(page.getByRole('tabpanel', { name: 'Configuration' })).toContainText('6,000 records / min')
})

test('the system page reads the manager’s health', async ({ page }) => {
  await open(page, '/system')
  await titled(page, 'System')
  // GET /system/health of the local stack: the real Postgres, and no worker processes.
  const services = page.getByRole('list', { name: 'Service health' })
  await expect(services.getByRole('listitem').filter({ hasText: 'Postgres' })).toContainText(/\d+ of \d+ connections/)
  await expect(services.getByRole('listitem').filter({ hasText: /^Manager/ })).toContainText('reflow-manager')
  await expect(page.getByRole('region', { name: 'Workers' })).toContainText('the manager runs every job itself')
})

test('the system page lists what the history sync has copied', async ({ page, request }) => {
  const status = await request.get(`${API}/analytics/status`, { failOnStatusCode: false })
  test.skip(!status.ok(), 'this deployment keeps no history (ANALYTICS_ENABLED is off)')
  await open(page, '/system')
  // GET /analytics/status: one row per stream the manager copies to ClickHouse.
  const sync = page.getByRole('region', { name: 'History sync' })
  for (const stream of ['executions', 'jobs']) {
    await expect(sync.getByRole('row').filter({ hasText: new RegExp(`^${stream}`) })).toContainText(/\d+ s/)
  }
})

test('a finished run’s steps are read back from the history', async ({ page, request }) => {
  const status = await request.get(`${API}/analytics/status`, { failOnStatusCode: false })
  test.skip(!status.ok(), 'this deployment keeps no history (ANALYTICS_ENABLED is off)')
  await startRun(page, 'e2e_ui_gateway')
  await expect(header(page)).toContainText('Completed', { timeout: 30_000 })
  // The sync copies an ended run within seconds; the panel reads /analytics/pipelines/{name}/steps.
  await expect(async () => {
    await open(page, '/pipelines/e2e_ui_gateway?tab=performance')
    await page.reload()
    await expect(page.getByRole('region', { name: 'Slowest steps' })).toContainText('ui_gateway_skip_three', { timeout: 3_000 })
  }).toPass({ timeout: 45_000 })
})

test('the overview and the pipelines list read their trends from the history', async ({ page, request }) => {
  const status = await request.get(`${API}/analytics/status`, { failOnStatusCode: false })
  test.skip(!status.ok(), 'this deployment keeps no history (ANALYTICS_ENABLED is off)')
  await startRun(page, 'e2e_ui_gateway')
  await expect(header(page)).toContainText('Completed', { timeout: 30_000 })
  await openPipelines(page)
  await expect(async () => {
    await page.reload()
    const row = page.getByRole('row').filter({ has: page.getByRole('link', { name: 'e2e_ui_gateway', exact: true }) })
    await expect(row).toContainText(/\d+(\.\d)?%/, { timeout: 3_000 })
  }).toPass({ timeout: 45_000 })
  await open(page, '/')
  const timeline = page.getByRole('region', { name: 'Timeline' })
  await page.locator('.range-button').click()
  await page.getByRole('button', { name: 'Last 7 days' }).click()
  await expect(page.getByRole('region', { name: 'Jobs finished' })).toContainText(/Finished[1-9]/)
  await expect(timeline.locator('[data-pipeline=e2e_ui_gateway]')).toBeVisible()
  await expect(timeline).not.toContainText('could not be read')
})

test('a run Postgres no longer holds opens its jobs from the history', async ({ page, request, errors }) => {
  const status = await request.get(`${API}/analytics/status`, { failOnStatusCode: false })
  test.skip(!status.ok(), 'this deployment keeps no history (ANALYTICS_ENABLED is off)')
  await startRun(page, 'e2e_ui_gateway')
  await expect(header(page)).toContainText('Completed', { timeout: 30_000 })
  const id = runId(page)
  await expect(async () => {
    expect((await request.get(`${API}/analytics/executions/${id}/jobs`)).ok()).toBe(true)
    expect((await (await request.get(`${API}/analytics/executions/${id}/jobs`)).json()).jobs).not.toHaveLength(0)
  }).toPass({ timeout: 45_000 })
  // Purging takes a day; the browser is told what the API answers after it, for this run alone.
  const purged = (path: string) => path === `/executions/${id}` || path.startsWith(`/executions/${id}/`)
  await page.route(
    (url) => purged(url.pathname),
    (route) => route.fulfill({ status: 404, json: { detail: 'Execution not found' } }),
  )
  await page.route(
    (url) => ['/analytics/executions', '/executions/page', '/executions'].includes(url.pathname),
    async (route) => {
      const answer = await route.fetch()
      const body = await answer.json()
      const left = (rows: { execution_id: string }[]) => rows.filter((e) => e.execution_id !== id)
      await route.fulfill({ response: answer, json: Array.isArray(body) ? left(body) : body.items ? { ...body, items: left(body.items) } : { ...body, executions: left(body.executions) } })
    },
  )
  // Nor is it pushed: an ended stream, so the console asks for the lists above.
  await page.route(
    (url) => url.pathname === '/events',
    (route) => route.fulfill({ status: 200, contentType: 'text/event-stream', body: '' }),
  )
  await page.reload()
  await expect(page.getByRole('note')).toContainText('Shown from history')
  await page.getByRole('tab', { name: /^Jobs/ }).click()
  await page.getByRole('button', { name: /^Open job/ }).first().click()
  const job = page.getByRole('dialog', { name: /^Job / })
  await expect(job).toContainText('ui_gateway_skip_three')
  await expect(job.getByRole('region', { name: 'Steps' })).toContainText('Send to the console')
  // The browser logs the 404s this test answered with; any other error still fails it.
  const answered = errors.filter((e) => e.includes('404') && e.includes(`/executions/${id}`))
  for (const e of answered) errors.splice(errors.indexOf(e), 1)
})

test('a failed job shows its trace, and a retried one the run that failed', async ({ page, request }) => {
  const status = await request.get(`${API}/analytics/status`, { failOnStatusCode: false })
  test.skip(!status.ok() || !(await status.json()).telemetry, 'this deployment has no telemetry (TELEMETRY_ENABLED is off)')
  await startRun(page, 'e2e_traces', {
    params: async (form) => {
      for (const [name, value] of Object.entries({ run: `console-${Date.now()}`, jobs: '3', fail_job: '1', retry_job: '2' }))
        await form.getByRole('textbox', { name: new RegExp(`^${name}\\b`) }).or(form.getByRole('spinbutton', { name: new RegExp(`^${name}\\b`) })).fill(value)
    },
  })
  await expect(header(page)).toContainText('Failed', { timeout: 30_000 })
  const id = runId(page)
  const jobs = await (await request.get(`${API}/executions/${id}/jobs?limit=10`)).json()
  const failed = jobs.find((j: { state: string }) => j.state === 'failed')
  const retried = jobs.find((j: { stats: { retry_count?: number } }) => j.stats.retry_count)

  // Its spans reach ClickHouse seconds after it ends: the drawer asks again until they have.
  await open(page, `/executions?run=${id}&view=jobs&job=${failed.job_id}`)
  const panel = page.getByRole('dialog', { name: /^Job / })
  const steps = panel.getByRole('region', { name: 'Steps' })
  await expect(steps.getByRole('listitem').filter({ hasText: 'e2e_traces_batch' })).toContainText('ValueError', { timeout: 30_000 })
  await expect(steps.getByRole('listitem').filter({ hasText: 'Read the job’s records' })).toContainText('5')
  // Its log is a link to the stack's KIBANA_URL, not lines the console made up.
  await expect(panel.getByRole('link', { name: 'View logs' })).toHaveAttribute('href', new RegExp(`^https://kibana\\.e2e\\.invalid/app/discover#.*${id}.*${failed.job_id}`))

  await open(page, `/executions?run=${id}&view=jobs&job=${retried.job_id}`)
  // The stack keeps the traces of half of the runs that did not fail (one that failed always is
  // kept). Without one the row's own times are drawn, so either way every step has its time.
  for (const name of ['Read the job', 'Remove duplicates', 'Send to API'])
    await expect(steps.getByRole('listitem').filter({ hasText: name })).toContainText(/\d( ms|s\b)/, { timeout: 30_000 })
  await expect(steps).not.toContainText('bars show the order')
  await panel.getByRole('button', { name: 'Attempt 1' }).click()
  await expect(panel).toContainText('ConnectionError')
  await expect(steps).toContainText('Failed here', { timeout: 30_000 })
})

test('the system page shows what each process uses', async ({ page, request }) => {
  const status = await request.get(`${API}/analytics/status`, { failOnStatusCode: false })
  test.skip(!status.ok() || !(await status.json()).telemetry, 'this deployment has no telemetry (TELEMETRY_ENABLED is off)')
  await open(page, '/system')
  const processes = page.getByRole('region', { name: 'Processes' })
  for (const service of ['api', 'reflow-manager']) {
    // The collector scrapes every 15 s; CPU needs two scrapes.
    await expect(processes.getByRole('row').filter({ hasText: new RegExp(`^${service}:`) })).toContainText(/\d\.\d\d cores\s*\d+ MiB/, { timeout: 60_000 })
  }
})

test('a run is followed live: one stream, and nothing asked for again', async ({ page }) => {
  const streams: (string | null)[] = []
  const stats: string[] = []
  page.on('request', (r) => {
    const { pathname, searchParams } = new URL(r.url())
    if (pathname === '/events') streams.push(searchParams.get('execution'))
    if (pathname.endsWith('/stats')) stats.push(pathname)
  })
  await startRun(page, 'e2e_ui_gateway')
  await expect(header(page)).toContainText('Completed')
  const id = runId(page)
  await expect.poll(() => streams.at(-1)).toBe(id)

  // Started elsewhere, a run is on the screen without the page asking again and again.
  await open(page, '/')
  await expect(page.locator(`[data-run="${id}"], .rt-bar.is-many`).first()).toBeVisible()
  const asked = stats.length
  const answer = await page.request.post(`${API}/pipelines/e2e_ui_gateway/run`, {
    headers: TOKEN ? { Authorization: `Bearer ${TOKEN}` } : {},
    params: { mode: 'local' },
  })
  expect(answer.ok(), await answer.text()).toBe(true)
  await open(page, `/executions?run=${(await answer.json()).execution_id}`)
  await expect(header(page)).toContainText('Completed')
  expect(stats.length - asked).toBeLessThanOrEqual(2) // the panel's own first read
})
