import type { Page } from '@playwright/test'
import { ago, execution, history, historyStatus, listedPipeline, stats, type FakeApi } from '../../fake/api'
import { expect, open, pick, test, titled } from '../fixtures'

const rows = (page: Page) => page.getByRole('table').getByRole('row').filter({ has: page.getByRole('cell') })
const state = (page: Page, name: string) => page.getByRole('group', { name: 'State' }).getByRole('button', { name, exact: true })
const next = (page: Page) => page.getByRole('button', { name: 'Next page' })
const previous = (page: Page) => page.getByRole('button', { name: 'Previous page' })
const filterBox = (page: Page) => page.getByRole('textbox', { name: 'Filter this page by execution ID or pipeline' })
const LIST = /^\/executions$/
const HISTORY = /^\/analytics\/executions$/
/** What the page asked of the list, not the console's own poll of the newest runs. */
const asked = (api: FakeApi) => api.sent('GET', LIST).filter((c) => c.query.limit === '16').map((c) => c.query)
const search = (page: Page) => new URL(page.url()).hash.split('?')[1] ?? ''

/** `n` runs named e-00, e-01…, the first the newest. */
function many(api: FakeApi, n: number, over = {}) {
  for (let i = 0; i < n; i++) api.db.executions.push(execution({ execution_id: `e-${String(i).padStart(2, '0')}`, created_at: ago(i + 1), ...over }))
}

test.describe('the list', () => {
  test('says it is loading until the runs have come', async ({ page, server }) => {
    const release = server.hold('GET', LIST)
    await open(page, '/executions', server)
    await expect(page.getByText('Loading…')).toBeVisible()
    await expect(page.getByLabel('Loading', { exact: true })).toBeVisible()
    await expect(page.getByText('No results')).toBeHidden()
    release()
    await expect(rows(page)).toHaveCount(3)
    await expect(page.getByText('1–3 of 3')).toBeVisible()
    await expect(page.getByText('Page 1')).toBeVisible()
    await expect(previous(page)).toBeDisabled()
    await expect(next(page)).toBeDisabled()
  })

  test('shows of each run what started it, how it ran and what it moved', async ({ page, api, server }) => {
    api.db.executions = [
      execution({ execution_id: 'e-plan-0001', state: 'pending', total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, plan_complete: false, created_at: ago(1), triggered_by: 'schedule' }),
      execution({ execution_id: 'e-some-0002', state: 'paused', created_at: ago(2), triggered_by: 'dlq', mode: 'local' }),
      execution({ execution_id: 'e-kids-0003', created_at: ago(3), triggered_by: 'pipeline_start', parent_execution_id: 'e-some-0002', depth: 2 }),
      execution({ execution_id: 'e-fail-0004', state: 'failed', total_jobs: 4, jobs_completed: 2, jobs_failed: 2, created_at: ago(30), completed_at: ago(20), triggered_by: 'run_pipeline', records_out: 12_345 }),
      execution({ execution_id: 'e-none-0005', state: 'completed', total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, records_out: 0, no_data: true, created_at: ago(40), completed_at: ago(39), triggered_by: 'api', reason: 'Replay after the mapping fix' }),
      execution({ execution_id: 'e-stop-0006', state: 'cancelled', plan_complete: false, total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, created_at: ago(50), completed_at: ago(49), mode: null, records_out: null, records_in: null, triggered_by: null }),
      execution({ execution_id: 'e-long-0007', state: 'completed', total_jobs: 1, jobs_completed: 1, created_at: ago(60 * 24 * 40), completed_at: ago(60 * 24 * 40 - 125) }),
    ]
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(7)
    const row = (id: string) => rows(page).filter({ has: page.getByRole('button', { name: `Copy ${id}` }) })

    await expect(row('e-plan-0001')).toContainText('Schedule · distributed')
    await expect(row('e-plan-0001')).toContainText('Planning jobs…')
    await expect(row('e-plan-0001').getByRole('cell').nth(4)).toHaveText('—')
    await expect(row('e-plan-0001').getByRole('cell').nth(5)).toHaveText('—')
    await expect(row('e-plan-0001').getByRole('cell').last()).toHaveText('Pending')
    await expect(row('e-some-0002')).toContainText('DLQ · local')
    await expect(row('e-some-0002').getByRole('cell').last()).toHaveText('Paused')
    await expect(row('e-kids-0003')).toContainText('Started by a job · depth 2 · distributed')
    await expect(row('e-kids-0003').getByRole('cell').nth(5)).toContainText('so far')
    await expect(row('e-kids-0003').getByRole('cell').last()).toHaveText('Running')
    await expect(row('e-fail-0004')).toContainText('Chained by a hook')
    await expect(row('e-fail-0004')).toContainText('4 jobs · 2 failed')
    await expect(row('e-fail-0004').getByRole('cell').nth(4)).toHaveText('12,345')
    await expect(row('e-fail-0004').getByRole('cell').nth(5)).toHaveText('10m 00s')
    await expect(row('e-none-0005')).toContainText('Manual / API')
    await expect(row('e-none-0005')).toContainText('No jobs')
    await expect(row('e-none-0005').getByTitle('Replay after the mapping fix')).toHaveText('Replay after the mapping fix')
    // Ended before its plan was whole; its totals and its mode were never kept.
    await expect(row('e-stop-0006')).toContainText('Planning did not finish')
    await expect(row('e-stop-0006')).not.toContainText('Manual / API ·')
    await expect(row('e-stop-0006').getByRole('cell').nth(4)).toHaveText('—')
    await expect(row('e-stop-0006').getByRole('cell').last()).toHaveText('Cancelled')
    await expect(row('e-long-0007').getByRole('cell').first()).toHaveText(/^\d\d:\d\d\d{1,2} [A-Z][a-z]+/)
    await expect(row('e-long-0007').getByRole('cell').nth(5)).toHaveText('2h 05m')
    await expect(row('e-long-0007')).toContainText('1 job')
  })

  test('says which runs are missing when there are none', async ({ page, api, server }) => {
    api.db.executions = []
    api.db.pipelines.push(listedPipeline({ name: 'idle' }))
    await open(page, '/executions', server)
    await expect(page.getByRole('heading', { name: 'No executions match these filters' })).toBeVisible()
    await expect(page.getByText('Widen the time range or pick another state.')).toBeVisible()
    await expect(page.getByText('No results')).toBeVisible()
    await pick(page, page.getByRole('combobox', { name: 'Pipeline', exact: true }), 'idle')
    await expect(page.getByText('idle has no runs in this range.')).toBeVisible()
    await state(page, 'Cancelled').click()
    await expect(page.getByText('idle has no cancelled runs in this range.')).toBeVisible()
  })

  test('sorts the page shown, and says that the pages do not follow', async ({ page, api, server }) => {
    api.db.executions = [
      execution({ execution_id: 'e-a', total_jobs: 7, state: 'completed', created_at: ago(10), completed_at: ago(9) }),
      execution({ execution_id: 'e-b', total_jobs: 90, state: 'completed', created_at: ago(20), completed_at: ago(15) }),
      execution({ execution_id: 'e-c', total_jobs: 40, state: 'completed', created_at: ago(30), completed_at: ago(27) }),
    ]
    await open(page, '/executions', server)
    const ids = async () => (await rows(page).getByRole('button', { name: /^Copy / }).allTextContents()).join()
    const column = (name: string) => page.getByRole('columnheader', { name })
    const by = (name: string) => page.getByRole('button', { name: `Sort by ${name}` }).click()
    await expect.poll(ids).toBe('e-a,e-b,e-c')
    await expect(column('Started')).toHaveAttribute('aria-sort', 'descending')
    await expect(page.getByText(/^Sorted within this page/)).toBeHidden()

    await by('Jobs')
    await expect.poll(ids).toBe('e-b,e-c,e-a')
    await expect(column('Jobs')).toHaveAttribute('aria-sort', 'descending')
    await expect(column('Started')).toHaveAttribute('aria-sort', 'none')
    await expect(page.getByText('Sorted within this page; pages go newest first.')).toBeVisible()
    await by('Jobs')
    await expect.poll(ids).toBe('e-a,e-c,e-b')
    await expect(column('Jobs')).toHaveAttribute('aria-sort', 'ascending')
    await by('Took')
    await expect.poll(ids).toBe('e-b,e-c,e-a')
    await by('Took')
    await expect(column('Took')).toHaveAttribute('aria-sort', 'ascending')
    await expect.poll(ids).toBe('e-a,e-c,e-b')
    await by('Started')
    await by('Started')
    await expect.poll(ids).toBe('e-c,e-b,e-a')
    await expect(column('Started')).toHaveAttribute('aria-sort', 'ascending')
  })

  test('opens a run from its row, from its name and by the keyboard, and marks it in the list', async ({ page, server }) => {
    await open(page, '/executions?state=failed', server)
    const panel = page.getByRole('dialog', { name: 'orders_sync' })
    await expect(rows(page)).toHaveCount(1)
    await rows(page).getByRole('cell', { name: 'Failed', exact: true }).click()
    await expect(panel).toBeVisible()
    expect(search(page)).toBe('state=failed&run=e-done-0002')
    await expect(page.locator('tr[data-open]')).toContainText('e-done-0')
    await page.keyboard.press('Escape')
    await expect(panel).toBeHidden()
    await expect(page.locator('tr[data-open]')).toHaveCount(0)
    expect(search(page)).toBe('state=failed')

    await rows(page).getByRole('link', { name: 'orders_sync' }).press('Enter')
    await expect(panel).toBeVisible()
    // Opening a run is a step of its own: Back closes it.
    await page.goBack()
    await expect(panel).toBeHidden()
    await expect(rows(page)).toHaveCount(1)
    // Copying the ID opens nothing.
    await rows(page).getByRole('button', { name: 'Copy e-done-0002' }).click()
    expect(search(page)).toBe('state=failed')
  })
})

test.describe('the filters', () => {
  for (const [name, param, sent] of [
    ['Active', 'active', 'pending,running,paused'],
    ['Failed', 'failed', 'failed'],
    ['Completed', 'completed', 'completed'],
    ['Cancelled', 'cancelled', 'cancelled'],
  ]) {
    test(`${name} is asked of the manager and kept in the address`, async ({ page, api, server }) => {
      api.db.executions.push(execution({ execution_id: 'e-stop-0004', state: 'cancelled', created_at: ago(200), completed_at: ago(199) }))
      await open(page, '/executions', server)
      await expect(rows(page)).toHaveCount(4)
      await state(page, name).click()
      await expect(rows(page)).toHaveCount(1)
      expect(search(page)).toBe(`state=${param}`)
      expect(asked(api).at(-1)).toMatchObject({ state: sent })
      await page.reload()
      await expect(state(page, name)).toHaveAttribute('aria-pressed', 'true')
      await expect(rows(page)).toHaveCount(1)
      await state(page, 'All').click()
      await expect(rows(page)).toHaveCount(4)
      expect(search(page)).toBe('')
    })
  }

  for (const [label, trigger] of [
    ['Manual / API', 'api'],
    ['Schedule', 'schedule'],
    ['DLQ', 'dlq'],
    ['Started by a job', 'pipeline_start'],
    ['Chained by a hook', 'run_pipeline'],
  ] as const) {
    test(`runs started by ${trigger} are found`, async ({ page, api, server }) => {
      api.db.executions = (['api', 'schedule', 'dlq', 'pipeline_start', 'run_pipeline'] as const).map((t, i) =>
        execution({ execution_id: `e-${i}`, pipeline_name: `by_${t}`, triggered_by: t, created_at: ago(i + 1) }),
      )
      await open(page, '/executions', server)
      await expect(rows(page)).toHaveCount(5)
      await pick(page, page.getByRole('combobox', { name: 'Started by' }), label)
      await expect(rows(page)).toHaveCount(1)
      await expect(rows(page)).toContainText(`by_${trigger}`)
      expect(search(page)).toBe(`trigger=${trigger}`)
      expect(asked(api).at(-1)!.triggered_by).toBe(trigger)
    })
  }

  test('a pipeline is found by typing, and all of them come back', async ({ page, api, server }) => {
    await open(page, '/executions', server)
    const list = page.getByRole('combobox', { name: 'Pipeline', exact: true })
    await list.click()
    await page.getByRole('combobox', { name: 'Search: Pipeline' }).fill('enr')
    await expect(page.getByRole('option')).toHaveCount(1)
    await page.keyboard.press('Enter')
    await expect(list).toHaveText('enrich_users')
    await expect(rows(page)).toHaveCount(1)
    expect(search(page)).toBe('pipeline=enrich_users')
    expect(asked(api).at(-1)!.pipeline).toBe('enrich_users')
    await pick(page, list, 'All pipelines')
    await expect(rows(page)).toHaveCount(3)
    expect(search(page)).toBe('')
  })

  test('without history the ranges end at a day', async ({ page, api, server }) => {
    api.db.executions.push(execution({ execution_id: 'e-day-0004', state: 'completed', created_at: ago(60 * 10), completed_at: ago(60 * 9) }))
    await open(page, '/executions', server)
    const range = page.getByRole('combobox', { name: 'Time range' })
    await expect(range).toContainText('Any time (about a day kept)')
    await range.click()
    for (const name of ['Last 7 days (needs history)', 'Last 30 days (needs history)']) await expect(page.getByRole('option', { name })).toHaveAttribute('aria-disabled', 'true')
    await page.getByRole('option', { name: 'Last 6 hours' }).click()
    await expect(rows(page)).toHaveCount(3)
    expect(search(page)).toBe('range=6h')
    const hours = (Date.now() - Date.parse(asked(api).at(-1)!.since)) / 3_600_000
    expect(hours).toBeGreaterThan(5.98)
    expect(hours).toBeLessThan(6.02)
    await pick(page, range, 'Last 24 hours')
    await expect(rows(page)).toHaveCount(4)
    await pick(page, range, /^Any time/)
    await expect.poll(() => search(page)).toBe('')
    expect(asked(api).at(-1)!.since).toBeUndefined()
  })

  test('add up, start at the newest page again and are cleared together', async ({ page, api, server }) => {
    many(api, 20, { state: 'failed', triggered_by: 'schedule' })
    await open(page, '/executions?state=failed', server)
    await next(page).click()
    await expect.poll(() => search(page)).toBe('state=failed&before=e-14')
    await pick(page, page.getByRole('combobox', { name: 'Started by' }), 'Schedule')
    await expect.poll(() => search(page)).toBe('state=failed&trigger=schedule')
    await pick(page, page.getByRole('combobox', { name: 'Time range' }), 'Last 24 hours')
    await pick(page, page.getByRole('combobox', { name: 'Pipeline', exact: true }), 'orders_sync')
    await expect.poll(() => asked(api).at(-1)).toMatchObject({ state: 'failed', triggered_by: 'schedule', pipeline: 'orders_sync' })
    expect(asked(api).at(-1)!.before).toBeUndefined()
    await page.getByRole('button', { name: 'Clear filters' }).click()
    expect(search(page)).toBe('')
    await expect(page.getByRole('button', { name: 'Clear filters' })).toBeHidden()
    await expect(state(page, 'All')).toHaveAttribute('aria-pressed', 'true')
  })

  test('the text box reads only the page shown, by pipeline or by ID', async ({ page, api, server }) => {
    api.db.executions[2].pipeline_name = 'UsersEU'
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(3)
    const before = asked(api).length
    await filterBox(page).pressSequentially('userse')
    await expect(rows(page)).toHaveCount(1)
    await expect(rows(page)).toContainText('UsersEU')
    expect(search(page)).toBe('q=userse')
    await filterBox(page).fill(' E-DONE')
    await expect(rows(page)).toHaveCount(1)
    await expect(rows(page)).toContainText('orders_sync')
    // Only the poll may have asked since, never for the text.
    expect(asked(api).slice(before).every((q) => !('q' in q))).toBe(true)

    await filterBox(page).fill('nothing like it')
    await expect(page.getByRole('heading', { name: 'No execution on this page matches' })).toBeVisible()
    await expect(page.getByText('The text filter reads only the page shown; page on, or clear it.')).toBeVisible()
    await page.getByRole('main').getByRole('button', { name: 'Clear filters' }).last().click()
    await expect(rows(page)).toHaveCount(3)
    await expect(filterBox(page)).toHaveValue('')
  })
})

test.describe('the pages', () => {
  test('go on from the last run shown and back, 15 at a time', async ({ page, api, server }) => {
    api.db.executions = []
    many(api, 40)
    await open(page, '/executions', server)
    await expect(page.getByText('1–15', { exact: true })).toBeVisible()
    await next(page).click()
    await expect(page.getByText('16–30', { exact: true })).toBeVisible()
    await expect(page.getByText('Page 2')).toBeVisible()
    expect(search(page)).toBe('before=e-14')
    expect(asked(api).at(-1)!.before).toBe('e-14')
    await next(page).click()
    await expect(page.getByText('31–40 of 40')).toBeVisible()
    await expect(rows(page)).toHaveCount(10)
    await expect(next(page)).toBeDisabled()

    // Another page of the console and back: it still knows the pages before it.
    await page.getByRole('link', { name: 'Schedules' }).first().click()
    await titled(page, 'Schedules')
    await page.goBack()
    await expect(page.getByText('31–40 of 40')).toBeVisible()
    await expect(page.getByText('Page 3')).toBeVisible()
    await previous(page).click()
    await expect(page.getByText('16–30', { exact: true })).toBeVisible()
    await previous(page).click()
    await expect(page.getByText('1–15', { exact: true })).toBeVisible()
    expect(search(page)).toBe('')
  })

  test('are not numbered when a link opened a later one', async ({ page, api, server }) => {
    api.db.executions = []
    many(api, 21)
    await open(page, '/executions?before=e-04', server)
    await expect(page.getByText('15 older runs')).toBeVisible()
    await expect(page.getByText(/^Page \d/)).toBeHidden()
    await next(page).click()
    await expect(page.getByText('1 older run', { exact: true })).toBeVisible()
    await previous(page).click()
    await expect.poll(() => search(page)).toBe('before=e-04')
    await previous(page).click()
    await expect(page.getByText('Page 1')).toBeVisible()
    expect(search(page)).toBe('')
  })
})

test.describe('with history on', () => {
  const day = 24 * 60

  test('any range the history keeps is listed, and pages go on from its own cursor', async ({ page, api, server }) => {
    api.db.history = history()
    api.db.executions = []
    many(api, 3)
    for (let i = 0; i < 20; i++) {
      api.db.purged.push(
        execution({ execution_id: `e-old-${String(i).padStart(2, '0')}`, state: 'failed', total_jobs: 9, jobs_completed: 6, jobs_failed: 3, created_at: ago(3 * day + i), completed_at: ago(3 * day + i - 2) }),
      )
    }
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(15)
    await expect(rows(page).nth(3)).toContainText('9 jobs · 3 failed')
    const sent = () => api.sent('GET', HISTORY).at(-1)!.query
    expect(sent().limit).toBe('15')
    // "Any time" is as far back as the history answers for.
    expect((Date.now() - Date.parse(sent().from)) / 86_400_000).toBeCloseTo(30, 1)
    await next(page).click()
    await expect(page.getByText('16–23 of 23')).toBeVisible()
    expect(search(page)).toBe('before=at-15')
    expect(sent().cursor).toBe('at-15')
    await previous(page).click()
    await expect(page.getByText('1–15', { exact: true })).toBeVisible()

    const range = page.getByRole('combobox', { name: 'Time range' })
    await expect(range).toContainText('Any time (30 days kept)')
    await pick(page, range, 'Last 24 hours')
    await expect(rows(page)).toHaveCount(3)
    await pick(page, range, 'Last 7 days')
    await expect(rows(page)).toHaveCount(15)
    await expect.poll(() => (Date.now() - Date.parse(sent().from)) / 86_400_000).toBeCloseTo(7, 1)
    await pick(page, range, 'Last 30 days')
    expect(search(page)).toBe('range=30d')

    await state(page, 'Active').click()
    await expect(rows(page)).toHaveCount(3)
    expect(sent().state).toBe('pending,running,paused')
    await state(page, 'Failed').click()
    await pick(page, page.getByRole('combobox', { name: 'Pipeline', exact: true }), 'orders_sync')
    await expect(rows(page)).toHaveCount(15)
    expect(sent()).toMatchObject({ state: 'failed', pipeline: 'orders_sync' })
    await pick(page, page.getByRole('combobox', { name: 'Started by' }), 'DLQ')
    await expect(page.getByText('orders_sync has no failed runs in this range.')).toBeVisible()
    expect(sent()).toMatchObject({ state: 'failed', triggered_by: 'dlq' })
  })

  test('a row the history kept no counts of shows none', async ({ page, api, server }) => {
    api.db.history = history()
    api.db.executions = []
    const { total_jobs: _t, jobs_completed: _c, jobs_failed: _f, deduplicated_jobs: _d, plan_complete: _p, completed_at: _e, triggered_by: _b, ...bare } = execution({ execution_id: 'e-bare-0001', state: 'failed', records_out: null, records_in: null })
    api.db.purged.push(bare as ReturnType<typeof execution>)
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(1)
    await expect(rows(page)).toContainText('Planning did not finish')
    await expect(rows(page).getByRole('cell').nth(4)).toHaveText('—')
  })

  test('a history of fewer days turns off the ranges it cannot answer', async ({ page, api, server }) => {
    api.db.history = history({ status: historyStatus({ max_range_days: 5 }) })
    await open(page, '/executions', server)
    const range = page.getByRole('combobox', { name: 'Time range' })
    await expect(range).toContainText('Any time (5 days kept)')
    await range.click()
    await expect(page.getByRole('option', { name: 'Last 24 hours' })).not.toHaveAttribute('aria-disabled', 'true')
    await expect(page.getByRole('option', { name: 'Last 7 days', exact: true })).toHaveAttribute('aria-disabled', 'true')
    await expect(page.getByRole('option', { name: 'Last 30 days (5 days kept)' })).toHaveAttribute('aria-disabled', 'true')
  })

  test('starts from the newest page when the history comes on under a later one', async ({ page, api, server }) => {
    await page.clock.install()
    api.db.history = history()
    many(api, 20)
    const mend = api.fail('GET', /^\/analytics\/status$/, 503)
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(15)
    await next(page).click()
    await expect(page.getByText('16–23 of 23')).toBeVisible()
    expect(api.sent('GET', HISTORY)).toHaveLength(0)
    mend()
    // The next reading of everything, every 15 s, finds the history on.
    await page.clock.runFor(16_000)
    await expect(page.getByText('Page 1')).toBeVisible()
    await expect(rows(page)).toHaveCount(15)
    await expect.poll(() => search(page)).toBe('')
    // A cursor of Postgres means nothing to the history.
    expect(api.sent('GET', HISTORY).length).toBeGreaterThan(0)
    expect(api.sent('GET', HISTORY).every((c) => c.query.cursor === undefined)).toBe(true)
  })

  const AWAY = { detail: 'The history (ClickHouse) did not answer' }

  test('lists what Postgres holds while ClickHouse is away, and all of them once it is back', async ({ page, api, server }) => {
    await page.clock.install()
    api.db.history = history()
    api.db.purged.push(execution({ execution_id: 'e-old-0009', pipeline_name: 'purged_run', state: 'completed', created_at: ago(3 * day), completed_at: ago(3 * day - 1) }))
    const mend = api.fail('GET', HISTORY, 503, AWAY)
    await open(page, '/executions?state=completed', server)
    await expect(page.getByRole('status').filter({ hasText: 'Only the runs Postgres still holds are listed: older ones are missing.' })).toBeVisible()
    await expect(rows(page)).toHaveCount(1)
    await page.clock.runFor(16_000)
    await expect.poll(() => api.sent('GET', HISTORY).length).toBeGreaterThan(2)
    // It is asked again with the page's own query, not a lighter one.
    expect(new Set(api.sent('GET', HISTORY).map((c) => `${c.query.state} ${c.query.limit}`))).toEqual(new Set(['completed 15']))
    mend()
    await page.clock.runFor(16_000)
    await expect(rows(page)).toHaveCount(2)
    await expect(rows(page).last()).toContainText('purged_run')
    await expect(page.getByText(/Only the runs Postgres/)).toBeHidden()
  })

  test('a later page cannot go on in Postgres, so it says that the history is away', async ({ page, api, server }) => {
    api.db.history = history()
    api.fail('GET', HISTORY, 503, AWAY)
    await open(page, '/executions?before=at-15', server)
    await expect(page.getByRole('heading', { name: 'The executions could not be read' })).toBeVisible()
    await expect(page.getByRole('main')).toContainText('The history (ClickHouse) did not answer')
    expect(asked(api)).toHaveLength(0)
  })
})

test.describe('when the list cannot be read', () => {
  test('it says why, and shows the runs as soon as it can', async ({ page, api, server }) => {
    const mend = api.fail('GET', LIST, 422, { detail: 'before: no execution e-gone' })
    await open(page, '/executions?before=e-gone', server)
    const section = page.locator('section').filter({ has: page.getByRole('heading', { name: 'The executions could not be read' }) })
    await expect(section).toContainText('before: no execution e-gone')
    await expect(section.getByText(/Loading|No results|older run/)).toBeHidden()
    mend()
    api.db.executions.push(execution({ execution_id: 'e-gone', created_at: ago(50) }))
    await expect(rows(page)).toHaveCount(1)
    await expect(page.getByText('1 older run', { exact: true })).toBeVisible()
  })

  test('the last answer stays, and is said to be the last', async ({ page, api, server }) => {
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(3)
    const mend = api.fail('GET', LIST, 502, { error: 'The manager is unavailable' })
    const note = page.getByRole('status').filter({ hasText: 'This is the last answer. The list could not be read again: The manager is unavailable' })
    await expect(note).toBeVisible()
    await expect(rows(page)).toHaveCount(3)
    mend()
    await expect(note).toBeHidden()
  })

  test('a deployment that went away is followed again once it is back', async ({ page, api, server }) => {
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(3)
    // A font still on its way would be an error of the page.
    await page.evaluate(() => document.fonts.ready.then(() => undefined))
    await server.down()
    await expect(page.getByText('This is the last answer. The list could not be read again: The API did not answer.')).toBeVisible()
    api.db.executions[0].state = 'paused'
    await server.up()
    await expect(rows(page).first()).toContainText('Paused')
    await expect(page.getByText(/This is the last answer/)).toBeHidden()
  })
})

test.describe('live', () => {
  const list = async (api: FakeApi) => {
    await expect.poll(() => api.streams!.filter((s) => s.open && s.execution === null).length).toBe(1)
    return api.streams!.find((s) => s.open && s.execution === null)!
  }

  test('a run that is pushed changes its row at once, and a new one is on the page soon', async ({ page, api, server }) => {
    await open(page, '/executions', server)
    await expect(rows(page).first()).toContainText('Running')
    const { runtime_params: _, ...row } = execution({ state: 'completed', jobs_completed: 10, records_out: 975, completed_at: ago(0) })
    Object.assign(api.db.executions[0], row)
    ;(await list(api)).send('executions', [row])
    await expect(rows(page).first()).toContainText('Completed')
    await expect(rows(page).first()).toContainText('975')

    const added = execution({ execution_id: 'e-new-0009', pipeline_name: 'enrich_users', state: 'pending', triggered_by: 'schedule', created_at: ago(0) })
    api.db.executions.unshift(added)
    const catalog = api.sent('GET', /^\/schedules$/).length
    ;(await list(api)).send('executions', [added])
    await expect(rows(page)).toHaveCount(4)
    await expect(rows(page).first()).toContainText('enrich_users')
    // A schedule fired: when it runs next has changed, so the schedules are read at once.
    await expect.poll(() => api.sent('GET', /^\/schedules$/).length).toBeGreaterThan(catalog)
  })

  test('while nothing is pushed the page is not read over and over', async ({ page, api, server }) => {
    await page.clock.install()
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(3)
    const before = api.sent('GET', LIST).length
    ;(await list(api)).send('executions', [])
    await expect.poll(async () => (await page.clock.runFor(3_000), asked(api).length)).toBeGreaterThan(1)
    const read = asked(api).length
    await page.clock.runFor(9_000)
    expect(asked(api)).toHaveLength(read)
    expect(before).toBeGreaterThan(0)
    // What no event tells (a run purged) is read all the same, every 15 s.
    await page.clock.runFor(9_000)
    await expect.poll(() => asked(api).length).toBeGreaterThan(read)
  })

  test('a run whose stats a page opened is not lost from the newest ones', async ({ page, api, server }) => {
    api.db.executions = []
    for (let i = 0; i < 203; i++) api.db.executions.push(execution({ execution_id: `e-${String(i).padStart(3, '0')}`, created_at: ago(i + 1) }))
    const far = api.db.executions[202]
    far.pipeline_name = 'far_away'
    api.db.stats.set(far.execution_id, stats(far))
    await open(page, `/executions?run=${far.execution_id}`, server)
    const panel = page.getByRole('dialog', { name: 'far_away' })
    await expect(panel).toBeVisible()
    const read = api.sent('GET', LIST).filter((c) => c.query.limit === '200').length
    await expect.poll(() => api.sent('GET', LIST).filter((c) => c.query.limit === '200').length).toBeGreaterThan(read + 1)
    await expect(panel).toBeVisible()
  })
})

test.describe('an address the console used to have', () => {
  for (const [was, now] of [
    ['', ''],
    ['?tab=errors&job=j-1', '&view=errors&job=j-1'],
    ['?jobs=failed', '&view=jobs&jobs=failed'],
  ]) {
    test(`leads to the run's panel: /executions/<id>${was}`, async ({ page, api, server }) => {
      api.db.jobs.set('e-done-0002', [])
      await open(page, `/executions/e-done-0002${was}`, server)
      await expect.poll(() => page.evaluate(() => location.hash)).toBe(`#/executions?run=e-done-0002${now}`)
      await expect(page.getByRole('dialog').first()).toBeVisible()
    })
  }
})

test('a refusal for a list that was left is not told of the next one', async ({ page, api, server }) => {
  await open(page, '/executions', server)
  await expect(rows(page)).toHaveCount(3)
  const release = server.hold('GET', LIST)
  const mend = api.fail('GET', LIST, 422, { detail: 'state: not one of the known ones' })
  await state(page, 'Failed').click()
  await expect.poll(() => asked(api).at(-1)!.state).toBe('failed')
  mend()
  const refused = page.waitForResponse((r) => r.url().includes('state=failed'))
  await state(page, 'All').click()
  release()
  expect((await refused).status()).toBe(422)
  await expect(rows(page)).toHaveCount(3)
  await expect(page.getByText('not one of the known ones')).toBeHidden()
})
