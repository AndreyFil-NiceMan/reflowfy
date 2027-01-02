import type { Page } from '@playwright/test'
import { ago, execution, history, historyStatus, listedPipeline, stats, type FakeApi } from '../../fake/api'
import { expect, filterBy, open, openFilter, test, titled } from '../fixtures'
import { painted } from '../bars'

const rows = (page: Page) => page.getByRole('table').getByRole('row').filter({ has: page.getByRole('cell') })
const chips = (page: Page) => page.getByRole('group', { name: 'Filters' })
const sortBy = (page: Page, says: string) => page.getByRole('button', { name: `Sort by ${says}`, exact: true }).click()
const next = (page: Page) => page.getByRole('button', { name: 'Next page' })
const previous = (page: Page) => page.getByRole('button', { name: 'Previous page' })
const LIST = /^\/executions\/page$/
const HISTORY = /^\/analytics\/executions$/
/** What the page asked of the list, not the console's own poll of the newest runs. */
const asked = (api: FakeApi) => api.sent('GET', LIST).filter((c) => c.query.limit === '15').map((c) => c.query)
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
    await expect(page.getByText('1–3 of 3 runs')).toBeVisible()
    await expect(page.getByText(/^Page 1/)).toBeVisible()
    await expect(previous(page)).toBeDisabled()
    await expect(next(page)).toBeDisabled()
  })

  test('draws the jobs of a run in whole pixels, to the end of its bar, however wide', async ({ page, api, server }) => {
    const ended = { state: 'failed' as const, created_at: ago(30), completed_at: ago(20) }
    api.db.executions = [
      execution({ ...ended, execution_id: 'e-half-0001', total_jobs: 300, jobs_completed: 150, jobs_failed: 150 }),
      execution({ ...ended, execution_id: 'e-tenth-0002', total_jobs: 300, jobs_completed: 270, jobs_failed: 30 }),
    ]
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(2)
    for (const width of [1280, 1440, 1600, 1920]) {
      await page.setViewportSize({ width, height: 900 })
      for (const bar of await page.locator('.flow').all()) {
        // To the whole pixel nearest to where its last part ends.
        const long = await bar.evaluate((b) => Math.round(b.lastElementChild!.getBoundingClientRect().right) - Math.round(b.getBoundingClientRect().left))
        expect((await painted(bar)).slice(0, long), `at ${width}`).not.toContain('other')
      }
    }
  })

  test('a part of a bar that stays is not covered by the one that moves beside it', async ({ page, api, server }) => {
    api.db.executions = [execution({ state: 'failed', total_jobs: 10, jobs_completed: 5, jobs_failed: 5, completed_at: ago(1) })]
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(1)
    const onTop = await page.locator('.flow').evaluate((bar) => {
      const [completed, failed] = bar.children
      const { left, top, width, height } = failed.getBoundingClientRect()
      // On its way it lies under half of the next one, so that no track shows between them.
      completed.animate([{ transform: 'scaleX(1.5)' }, { transform: 'scaleX(1.5)' }], 60_000)
      return document.elementFromPoint(left + width / 4, top + height / 2) === failed
    })
    expect(onTop).toBe(true)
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

    await expect(row('e-plan-0001')).toContainText(/distributed\s*Schedule/)
    await expect(row('e-plan-0001')).toContainText('Planning jobs…')
    await expect(row('e-plan-0001').getByRole('cell').nth(5)).toHaveText('—')
    await expect(row('e-plan-0001').getByRole('cell').nth(6)).toHaveText(/so far$/)
    await expect(row('e-plan-0001').getByRole('cell').last()).toHaveText('Pending')
    await expect(row('e-some-0002')).toContainText(/local\s*DLQ/)
    await expect(row('e-some-0002').getByRole('cell').last()).toHaveText('Paused')
    await expect(row('e-kids-0003')).toContainText(/distributed · depth 2\s*Started by a job/)
    await expect(row('e-kids-0003').getByRole('cell').nth(6)).toContainText('so far')
    await expect(row('e-kids-0003').getByRole('cell').last()).toHaveText('Running')
    await expect(row('e-fail-0004')).toContainText('Chained by a hook')
    await expect(row('e-fail-0004')).toContainText('4 jobs · 2 failed')
    await expect(row('e-fail-0004').getByRole('cell').nth(5)).toHaveText('12,345')
    await expect(row('e-fail-0004').getByRole('cell').nth(6)).toHaveText('10m 00s')
    await expect(row('e-none-0005')).toContainText('Manual / API')
    await expect(row('e-none-0005')).toContainText('No jobs')
    await expect(row('e-none-0005').getByTitle('Replay after the mapping fix')).toHaveText('Replay after the mapping fix')
    // Ended before its plan was whole; its totals and its mode were never kept.
    await expect(row('e-stop-0006')).toContainText('Planning did not finish')
    await expect(row('e-stop-0006')).not.toContainText(/distributed|local/)
    await expect(row('e-stop-0006').getByRole('cell').nth(5)).toHaveText('—')
    await expect(row('e-stop-0006').getByRole('cell').last()).toHaveText('Cancelled')
    await expect(row('e-long-0007').getByRole('cell').first()).toHaveText(/^\d\d:\d\d\d{1,2} [A-Z][a-z]+/)
    await expect(row('e-long-0007').getByRole('cell').nth(6)).toHaveText('2h 05m')
    await expect(row('e-long-0007')).toContainText('1 job')
  })

  test('says which runs are missing when there are none', async ({ page, api, server }) => {
    api.db.executions = []
    api.db.pipelines.push(listedPipeline({ name: 'idle' }))
    await open(page, '/executions', server)
    await expect(page.getByRole('heading', { name: 'No executions', exact: true })).toBeVisible()
    await expect(page.getByText('Nothing has run yet, or its runs are no longer kept.')).toBeVisible()
    await expect(page.getByText('No results')).toBeVisible()
    // The filters are in the columns, so those stay.
    await filterBy(page, 'Pipeline', /^idle/)
    await expect(page.getByRole('heading', { name: 'No executions match these filters' })).toBeVisible()
    await expect(chips(page)).toContainText('0 runs')
    await page.getByRole('button', { name: 'Clear all filters' }).click()
    await expect(page.getByRole('heading', { name: 'No executions', exact: true })).toBeVisible()
    expect(search(page)).toBe('')
  })

  test('is sorted by the arrow of a column, over all pages', async ({ page, api, server }) => {
    api.db.executions = []
    many(api, 16, { total_jobs: 5, state: 'completed', completed_at: ago(0) })
    // The oldest run, on the second page until the list is sorted by its jobs.
    api.db.executions.push(
      execution({ execution_id: 'z-most', pipeline_name: 'a_first', total_jobs: 90, records_out: 1, state: 'completed', created_at: ago(500), completed_at: ago(499.9) }),
      execution({ execution_id: 'z-none', pipeline_name: 'z_last', total_jobs: 0, records_out: 7_000_000, state: 'completed', created_at: ago(600), completed_at: ago(100) }),
    )
    await open(page, '/executions', server)
    const top = () => rows(page).first().getByRole('button', { name: /^Copy / }).textContent()
    const column = (name: string) => page.getByRole('columnheader', { name, exact: true })
    await expect(page.getByText('1–15 of 18 runs')).toBeVisible()
    await expect(page.getByText('Page 1 of 2')).toBeVisible()
    await expect(column('Started')).toHaveAttribute('aria-sort', 'descending')
    await expect(page.getByText('Sorted by start, newest first, over all pages')).toBeVisible()
    // Page 2, to see that another order starts at its own first page.
    await next(page).click()
    await expect(rows(page)).toHaveCount(3)

    for (const [says, name, first, sent] of [
      ['jobs, most first', 'Jobs', 'z-most', 'jobs desc'],
      ['jobs, fewest first', 'Jobs', 'z-none', 'jobs asc'],
      ['pipeline, first name first', 'Pipeline', 'z-most', 'pipeline asc'],
      ['pipeline, last name first', 'Pipeline', 'z-none', 'pipeline desc'],
      ['records out, most first', 'Records out', 'z-none', 'records_out desc'],
      ['records out, fewest first', 'Records out', 'z-most', 'records_out asc'],
      ['time taken, longest first', 'Took', 'z-none', 'duration desc'],
      ['time taken, shortest first', 'Took', 'z-most', 'duration asc'],
    ]) {
      await sortBy(page, says)
      await expect.poll(top).toBe(first)
      await expect(column(name)).toHaveAttribute('aria-sort', sent.endsWith('desc') ? 'descending' : 'ascending')
      await expect(column('Started')).toHaveAttribute('aria-sort', 'none')
      await expect.poll(() => asked(api).at(-1)).toMatchObject({ sort: sent.split(' ')[0], order: sent.split(' ')[1] })
      await expect.poll(() => asked(api).at(-1)!.cursor).toBeUndefined()
      await expect(page.getByText('Page 1 of 2')).toBeVisible()
    }
    expect(search(page)).toBe('sort=duration&order=asc')
    await next(page).click()
    await expect(rows(page)).toHaveCount(3)
    await expect(page.getByText('16–18 of 18 runs')).toBeVisible()
    await page.reload()
    await expect(column('Took')).toHaveAttribute('aria-sort', 'ascending')
    await sortBy(page, 'start, newest first')
    await expect.poll(top).toBe('e-00')
    expect(search(page)).toBe('')
    await sortBy(page, 'start, oldest first')
    await expect.poll(top).toBe('z-none')
    expect(search(page)).toBe('order=asc')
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
  test('a column that has nothing to filter by is one button, and one that cannot be sorted has no arrow', async ({ page, server }) => {
    await open(page, '/executions', server)
    const buttons = (name: string) => page.getByRole('columnheader', { name, exact: true }).getByRole('button')
    for (const name of ['Started', 'Pipeline', 'Jobs']) await expect(buttons(name)).toHaveCount(2)
    for (const name of ['Started by', 'Execution', 'Records out', 'Took', 'State']) await expect(buttons(name)).toHaveCount(1)
  })

  test('states are asked of the manager, one or several, and kept in the address', async ({ page, api, server }) => {
    api.db.executions.push(execution({ execution_id: 'e-stop-0004', state: 'cancelled', created_at: ago(200), completed_at: ago(199) }))
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(4)
    const menu = await openFilter(page, 'State')
    await expect(menu.getByRole('checkbox')).toHaveCount(6)
    await expect(menu).toContainText(/Running\s*1\s*Pending\s*0\s*Paused\s*0\s*Completed\s*1\s*Failed\s*1\s*Cancelled\s*1/)
    await menu.getByRole('checkbox', { name: /Failed/ }).click()
    await expect(rows(page)).toHaveCount(1)
    // The counts of the other states stay: they say what ticking them adds.
    await expect(menu).toContainText(/Cancelled\s*1/)
    await menu.getByRole('checkbox', { name: /Cancelled/ }).click()
    await expect(rows(page)).toHaveCount(2)
    expect(search(page)).toBe('state=failed%2Ccancelled')
    await expect.poll(() => asked(api).at(-1)).toMatchObject({ state: 'failed,cancelled' })
    await page.keyboard.press('Escape')
    await expect(menu).toBeHidden()
    await page.reload()
    await expect(chips(page)).toContainText('2 runs')
    await expect(chips(page)).toContainText('State: Failed, Cancelled')
    await (await openFilter(page, 'State')).getByRole('button', { name: 'Clear this filter' }).click()
    await expect(rows(page)).toHaveCount(4)
    expect(search(page)).toBe('')
  })

  test('an old link to the active runs ticks every state a run is open in', async ({ page, api, server }) => {
    await open(page, '/executions?state=active', server)
    await expect(rows(page)).toHaveCount(1)
    await expect(chips(page)).toContainText('State: Pending, Running, Paused')
    await expect.poll(() => asked(api).at(-1)).toMatchObject({ state: 'pending,running,paused' })
    await filterBy(page, 'State', /Paused/)
    await expect.poll(() => search(page)).toBe('state=pending%2Crunning')
  })

  test('runs without jobs are hidden with one checkbox', async ({ page, api, server }) => {
    api.db.executions.push(execution({ execution_id: 'e-none-0004', state: 'completed', total_jobs: 0, jobs_completed: 0, no_data: true, created_at: ago(300), completed_at: ago(299) }))
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(4)
    const menu = await openFilter(page, 'Jobs')
    // Failed runs are the State column's to find.
    await expect(menu.getByRole('checkbox')).toHaveCount(1)
    await expect(menu).toContainText(/Only runs with jobs\s*3/)
    await menu.getByRole('checkbox').click()
    await expect(rows(page)).toHaveCount(3)
    await expect(rows(page).filter({ hasText: 'No jobs' })).toHaveCount(0)
    await expect(chips(page)).toContainText('Jobs: With jobs')
    await expect.poll(() => asked(api).at(-1)).toMatchObject({ jobs: 'some' })
    await menu.getByRole('checkbox').click()
    await expect(rows(page)).toHaveCount(4)
    expect(search(page)).toBe('')
  })

  test('an old link to the runs with failed jobs still lists them', async ({ page, api, server }) => {
    await open(page, '/executions?jobs=failed', server)
    await expect(rows(page)).toHaveCount(1)
    await expect(chips(page)).toContainText('Jobs: With failed jobs')
    await expect.poll(() => asked(api).at(-1)).toMatchObject({ jobs: 'failed' })
    // The checkbox takes the place of what the link held.
    await filterBy(page, 'Jobs', /Only runs with jobs/)
    await expect.poll(() => search(page)).toBe('jobs=some')
  })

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
      await filterBy(page, 'Started by', new RegExp(`^${label}`))
      await expect(rows(page)).toHaveCount(1)
      await expect(rows(page)).toContainText(`by_${trigger}`)
      expect(search(page)).toBe(`trigger=${trigger}`)
      await expect.poll(() => asked(api).at(-1)!.triggered_by).toBe(trigger)
    })
  }

  test('pipelines are found by name or folder, and several are listed together', async ({ page, api, server }) => {
    api.db.executions.push(execution({ execution_id: 'e-gone-0004', pipeline_name: 'UsersEU', state: 'completed', created_at: ago(300), completed_at: ago(299) }))
    await open(page, '/executions', server)
    const menu = await openFilter(page, 'Pipeline')
    const box = menu.getByRole('textbox', { name: 'Search pipelines or folders' })
    await expect(box).toBeFocused()
    await page.keyboard.type('users')
    // One of the two is deployed no more, but its runs are still listed.
    await expect(menu.getByRole('checkbox')).toHaveCount(2)
    await expect(menu).toContainText(/UsersEU\s*not deployed\s*1/)
    await menu.getByRole('button', { name: 'Select all 2 found' }).click()
    await expect(rows(page)).toHaveCount(2)
    expect(search(page)).toBe('pipeline=enrich_users&pipeline=UsersEU')
    await expect.poll(() => api.sent('GET', LIST).filter((c) => c.query.limit === '15').at(-1)!.pipelines).toEqual(['enrich_users', 'UsersEU'])
    await box.fill('')
    // What is ticked was not taken away by the search, and the others still count their runs.
    await expect(menu.getByRole('checkbox', { checked: true })).toHaveCount(2)
    await expect(menu.getByText('orders_sync').locator('..').locator('..')).toContainText('2')
    await menu.getByRole('checkbox', { name: /UsersEU/ }).click()
    await expect(rows(page)).toHaveCount(1)
    await box.fill('nothing like it')
    await expect(menu).toContainText('No pipeline matches.')
    await page.keyboard.press('Escape')
    await page.getByRole('button', { name: 'Clear Pipeline' }).click()
    await expect(rows(page)).toHaveCount(4)
    expect(search(page)).toBe('')
  })

  test('many pipelines are shortened above the list', async ({ page, server }) => {
    await open(page, '/executions?pipeline=a&pipeline=b&pipeline=c&pipeline=d', server)
    await expect(chips(page)).toContainText('Pipeline: a, b and 2 more')
  })

  test('a long name leaves the button that clears it in reach', async ({ page, server }) => {
    await open(page, `/executions?pipeline=${'long_name_'.repeat(20)}`, server)
    await page.getByRole('button', { name: 'Clear Pipeline' }).click()
    expect(search(page)).toBe('')
  })

  test('more pipelines than an address can hold are not selected at once, and the menu says so', async ({ page, api, server }) => {
    for (let i = 0; i < 101; i++) api.db.executions.push(execution({ execution_id: `m-${i}`, pipeline_name: `mass_${i}`, created_at: ago(30 + i) }))
    await open(page, '/executions', server)
    const menu = await openFilter(page, 'Pipeline')
    const box = menu.getByRole('textbox', { name: 'Search pipelines or folders' })
    await box.fill('mass')
    await expect(menu).toContainText('101 found. Search for fewer than 101 to select all at once.')
    await expect(menu.getByRole('button', { name: /^Select all/ })).toBeHidden()
    await box.fill('mass_1')
    await expect(menu.getByRole('button', { name: 'Select all 12 found' })).toBeVisible()
  })

  test('an order or a range no list has is the usual one', async ({ page, api, server }) => {
    await open(page, '/executions?sort=toString&range=toString', server)
    await expect(page.getByText('Sorted by start, newest first, over all pages')).toBeVisible()
    await expect(chips(page)).toBeHidden()
    expect(asked(api).at(-1)).toMatchObject({ sort: 'created_at', order: 'desc' })
  })

  test('a run is found by its ID on any page, asked once the typing stops', async ({ page, api, server }) => {
    api.db.executions = []
    many(api, 30)
    api.db.executions.push(execution({ execution_id: 'sched-nightly-5e6f7a8b', triggered_by: 'schedule', created_at: ago(900) }))
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(15)
    const menu = await openFilter(page, 'Execution')
    // As the list shows it: the ending of a schedule's run.
    await menu.getByRole('textbox', { name: 'Execution ID' }).pressSequentially('5E6F7A8B')
    await expect(rows(page)).toHaveCount(1)
    expect(search(page)).toBe('id=5E6F7A8B')
    expect(asked(api).filter((q) => q.id).every((q) => q.id === '5E6F7A8B')).toBe(true)
    await menu.getByRole('button', { name: 'Clear this filter' }).click()
    await expect(rows(page)).toHaveCount(15)
  })

  test('without history the ranges end at a day', async ({ page, api, server }) => {
    api.db.executions.push(execution({ execution_id: 'e-day-0004', state: 'completed', created_at: ago(60 * 10), completed_at: ago(60 * 9) }))
    await open(page, '/executions', server)
    const menu = await openFilter(page, 'Started')
    await expect(menu.getByRole('button', { name: 'Any time (about a day kept)' })).toHaveAttribute('aria-pressed', 'true')
    for (const name of ['Last 7 days (needs history)', 'Last 30 days (needs history)']) await expect(menu.getByRole('button', { name })).toBeDisabled()
    await menu.getByRole('button', { name: 'Last 6 hours' }).click()
    await expect(rows(page)).toHaveCount(3)
    expect(search(page)).toBe('range=6h')
    const hours = (Date.now() - Date.parse(asked(api).at(-1)!.since)) / 3_600_000
    expect(hours).toBeGreaterThan(5.98)
    expect(hours).toBeLessThan(6.02)
    await menu.getByRole('button', { name: 'Last 24 hours' }).click()
    await expect(rows(page)).toHaveCount(4)
    await menu.getByRole('button', { name: /^Any time/ }).click()
    await expect.poll(() => search(page)).toBe('')
    await expect.poll(() => asked(api).at(-1)!.since).toBeUndefined()
  })

  test('add up, start at the newest page again and are cleared together', async ({ page, api, server }) => {
    many(api, 20, { state: 'failed', triggered_by: 'schedule' })
    await open(page, '/executions?state=failed', server)
    await next(page).click()
    await expect.poll(() => search(page)).toBe('state=failed&after=e-14')
    await filterBy(page, 'Started by', /Schedule/)
    await expect.poll(() => search(page)).toBe('state=failed&trigger=schedule')
    await filterBy(page, 'Started', 'Last 24 hours')
    await filterBy(page, 'Pipeline', /orders_sync/)
    await sortBy(page, 'jobs, most first')
    await expect.poll(() => asked(api).at(-1)).toMatchObject({ state: 'failed', triggered_by: 'schedule', pipeline: 'orders_sync' })
    await expect.poll(() => asked(api).at(-1)!.cursor).toBeUndefined()
    for (const text of ['20 runs', 'Started: Last 24 hours', 'Pipeline: orders_sync', 'Started by: Schedule', 'State: Failed']) await expect(chips(page)).toContainText(text)
    await page.getByRole('button', { name: 'Clear State' }).click()
    await expect.poll(() => search(page)).not.toContain('state=')
    await page.getByRole('button', { name: 'Clear all' }).click()
    // The order is not a filter.
    expect(search(page)).toBe('sort=jobs')
    await expect(chips(page)).toBeHidden()
  })
})

test.describe('the pages', () => {
  test('say how many runs there are now, when runs of the pages before left the list', async ({ page, api, server }) => {
    api.db.executions = []
    many(api, 20, { state: 'running', completed_at: null })
    await open(page, '/executions?state=running', server)
    await next(page).click()
    await expect(page.getByText('16–20 of 20 runs')).toBeVisible()
    await expect(page.getByText('Page 2 of 2')).toBeVisible()
    const end = (runs: typeof api.db.executions) => runs.forEach((e) => Object.assign(e, { state: 'completed', completed_at: ago(0) }))
    end(api.db.executions.slice(0, 15))
    // The counts are read every 10 s.
    await expect(page.getByText('5 of 5 runs')).toBeVisible({ timeout: 20_000 })
    await expect(chips(page)).toContainText('5 runs')
    await expect(page.getByText(/^Page 2/)).toHaveText('Page 2')
    end(api.db.executions)
    await expect(page.getByRole('heading', { name: 'No more executions' })).toBeVisible({ timeout: 20_000 })
    await expect(chips(page)).toContainText('0 runs', { timeout: 20_000 })
    await page.getByRole('button', { name: 'Go to the first page' }).click()
    expect(search(page)).toBe('state=running')
    await expect(page.getByRole('heading', { name: 'No executions match these filters' })).toBeVisible()
  })

  test('the last one does not say there is another after it when runs start', async ({ page, api, server }) => {
    api.db.executions = []
    many(api, 20)
    await open(page, '/executions', server)
    await next(page).click()
    await expect(page.getByText('16–20 of 20 runs')).toBeVisible()
    for (let i = 0; i < 14; i++) api.db.executions.push(execution({ execution_id: `new-${i}`, created_at: ago(0) }))
    // The counts are read every 10 s.
    await expect(page.getByText('5 of 34 runs')).toBeVisible({ timeout: 20_000 })
    await expect(page.getByText(/^Page 2/)).toHaveText('Page 2')
    await expect(next(page)).toBeDisabled()
  })

  test('go on from the last run shown and back, 15 at a time', async ({ page, api, server }) => {
    api.db.executions = []
    many(api, 40)
    await open(page, '/executions', server)
    await expect(page.getByText(/^1–15 of/)).toBeVisible()
    await next(page).click()
    await expect(page.getByText('16–30 of 40 runs')).toBeVisible()
    await expect(page.getByText(/^Page 2/)).toBeVisible()
    expect(search(page)).toBe('after=e-14')
    await expect.poll(() => asked(api).at(-1)!.cursor).toBe('e-14')
    await next(page).click()
    await expect(page.getByText('31–40 of 40 runs')).toBeVisible()
    await expect(rows(page)).toHaveCount(10)
    await expect(next(page)).toBeDisabled()

    // Another page of the console and back: it still knows the pages before it.
    await page.getByRole('link', { name: 'Schedules' }).first().click()
    await titled(page, 'Schedules')
    await page.goBack()
    await expect(page.getByText('31–40 of 40 runs')).toBeVisible()
    await expect(page.getByText(/^Page 3/)).toBeVisible()
    await previous(page).click()
    await expect(page.getByText('16–30 of 40 runs')).toBeVisible()
    await previous(page).click()
    await expect(page.getByText(/^1–15 of/)).toBeVisible()
    expect(search(page)).toBe('')
  })

  test('are not numbered when a link opened a later one', async ({ page, api, server }) => {
    api.db.executions = []
    many(api, 21)
    await open(page, '/executions?after=e-04', server)
    await expect(page.getByText('15 of 21 runs')).toBeVisible()
    await expect(page.getByText(/^Page \d/)).toBeHidden()
    await next(page).click()
    await expect(page.getByText('1 of 21 runs')).toBeVisible()
    await previous(page).click()
    await expect.poll(() => search(page)).toBe('after=e-04')
    await previous(page).click()
    await expect(page.getByText(/^Page 1/)).toBeVisible()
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
    await expect.poll(() => sent().limit).toBe('15')
    // "Any time" is as far back as the history answers for.
    expect((Date.now() - Date.parse(sent().from)) / 86_400_000).toBeCloseTo(30, 1)
    await next(page).click()
    await expect(page.getByText('16–23 of 23 runs')).toBeVisible()
    expect(search(page)).toBe('after=at-15')
    await expect.poll(() => sent().cursor).toBe('at-15')
    await previous(page).click()
    await expect(page.getByText(/^1–15 of/)).toBeVisible()

    const times = await openFilter(page, 'Started')
    await expect(times.getByRole('button', { name: 'Any time (30 days kept)' })).toHaveAttribute('aria-pressed', 'true')
    await times.getByRole('button', { name: 'Last 24 hours' }).click()
    await expect(rows(page)).toHaveCount(3)
    await times.getByRole('button', { name: 'Last 7 days' }).click()
    await expect(rows(page)).toHaveCount(15)
    await expect.poll(() => (Date.now() - Date.parse(sent().from)) / 86_400_000).toBeCloseTo(7, 1)
    await times.getByRole('button', { name: 'Last 30 days' }).click()
    expect(search(page)).toBe('range=30d')
    await page.keyboard.press('Escape')

    await filterBy(page, 'State', /Running/)
    await expect(rows(page)).toHaveCount(3)
    await expect(chips(page)).toContainText('3 runs')
    await filterBy(page, 'State', /Running/, /Failed/)
    await filterBy(page, 'Pipeline', /orders_sync/)
    await expect(rows(page)).toHaveCount(15)
    await expect.poll(sent).toMatchObject({ state: 'failed', pipeline: 'orders_sync' })
    await expect(chips(page)).toContainText('20 runs')
    const counted = () => api.sent('GET', /^\/analytics\/executions\/counts$/).at(-1)!.query
    await expect.poll(counted).toMatchObject({ state: 'failed', pipeline: 'orders_sync' })
    expect((Date.now() - Date.parse(counted().from)) / 86_400_000).toBeCloseTo(30, 1)
    await filterBy(page, 'Started by', /DLQ/)
    await expect(page.getByRole('heading', { name: 'No executions match these filters' })).toBeVisible()
    await expect.poll(sent).toMatchObject({ state: 'failed', triggered_by: 'dlq' })
  })

  test('a row the history kept no counts of shows none', async ({ page, api, server }) => {
    api.db.history = history()
    api.db.executions = []
    const { total_jobs: _t, jobs_completed: _c, jobs_failed: _f, deduplicated_jobs: _d, plan_complete: _p, completed_at: _e, triggered_by: _b, ...bare } = execution({ execution_id: 'e-bare-0001', state: 'failed', records_out: null, records_in: null })
    api.db.purged.push(bare as ReturnType<typeof execution>)
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(1)
    await expect(rows(page)).toContainText('Planning did not finish')
    await expect(rows(page).getByRole('cell').nth(5)).toHaveText('—')
  })

  test('a history of fewer days turns off the ranges it cannot answer', async ({ page, api, server }) => {
    api.db.history = history({ status: historyStatus({ max_range_days: 5 }) })
    await open(page, '/executions', server)
    const menu = await openFilter(page, 'Started')
    await expect(menu.getByRole('button', { name: 'Any time (5 days kept)' })).toBeVisible()
    await expect(menu.getByRole('button', { name: 'Last 24 hours' })).toBeEnabled()
    for (const name of ['Last 7 days (5 days kept)', 'Last 30 days (5 days kept)']) await expect(menu.getByRole('button', { name })).toBeDisabled()
  })

  test('starts from the newest page when the history comes on under a later one', async ({ page, api, server }) => {
    await page.clock.install()
    api.db.history = history()
    many(api, 20)
    const mend = api.fail('GET', /^\/analytics\/status$/, 503)
    await open(page, '/executions', server)
    await expect(rows(page)).toHaveCount(15)
    await next(page).click()
    await expect(page.getByText('16–23 of 23 runs')).toBeVisible()
    expect(api.sent('GET', HISTORY)).toHaveLength(0)
    mend()
    // The next reading of everything, every 15 s, finds the history on.
    await page.clock.runFor(16_000)
    await expect(page.getByText(/^Page 1/)).toBeVisible()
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
    await open(page, '/executions?after=at-15', server)
    await expect(page.getByRole('heading', { name: 'The executions could not be read' })).toBeVisible()
    await expect(page.getByRole('main')).toContainText('The history (ClickHouse) did not answer')
    expect(asked(api)).toHaveLength(0)
  })
})

test.describe('when the list cannot be read', () => {
  test('it says why, and shows the runs as soon as it can', async ({ page, api, server }) => {
    const mend = api.fail('GET', LIST, 422, { detail: 'before: no execution e-gone' })
    await open(page, '/executions?after=e-gone', server)
    const section = page.locator('section').filter({ has: page.getByRole('heading', { name: 'The executions could not be read' }) })
    await expect(section).toContainText('before: no execution e-gone')
    await expect(section.getByText(/Loading|No results| runs?$|Page \d+ of/)).toBeHidden()
    mend()
    api.db.executions.push(execution({ execution_id: 'e-gone', created_at: ago(50) }))
    await expect(rows(page)).toHaveCount(1)
    await expect(page.getByText('1 of 4 runs')).toBeVisible()
  })

  test('the list is shown all the same when only the counts cannot be read', async ({ page, api, server }) => {
    api.fail('GET', /^\/executions\/counts$/, 502, { error: 'The manager is unavailable' })
    many(api, 20)
    await open(page, '/executions', server)
    await expect(page.getByText('1–15', { exact: true })).toBeVisible()
    await expect(page.getByText('Page 1', { exact: true })).toBeVisible()
    await expect((await openFilter(page, 'State')).getByRole('checkbox')).toHaveCount(6)
    await page.keyboard.press('Escape')
    await next(page).click()
    // How many there are nobody says: runs of the page before may have left the list.
    await expect(page.getByText('16–23', { exact: true })).toBeVisible()
    await page.reload()
    await expect(rows(page)).toHaveCount(8)
    await expect(page.getByText('8', { exact: true })).toBeVisible()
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

  for (const [name, sort, before, after] of [
    ['records', 'records_out', { records_out: 44 }, { records_out: 50 }],
    ['jobs', 'jobs', { total_jobs: 44 }, { total_jobs: 50 }],
    ['time', 'duration', { state: 'completed', started_at: ago(9), completed_at: ago(5) }, { state: 'running', started_at: ago(9), completed_at: null }],
  ] as const) {
    test(`sorted by ${name}, a run that is pushed takes its place at once`, async ({ page, api, server }) => {
      const other = { records_out: 49, total_jobs: 49, started_at: ago(30), completed_at: ago(23) }
      api.db.executions = [execution({ execution_id: 'e-moves', pipeline_name: 'moves', ...before }), execution({ execution_id: 'e-stays', pipeline_name: 'stays', state: 'completed', ...other })]
      await open(page, `/executions?sort=${sort}`, server)
      await expect(rows(page).first()).toContainText('stays')
      await expect(rows(page).nth(1)).toContainText('moves')
      const stream = await list(api)
      // The page itself is not read again meanwhile.
      const release = server.hold('GET', /^\/executions\/page$/)
      Object.assign(api.db.executions[0], after)
      stream.send('executions', [api.db.executions[0]])
      await expect(rows(page).first()).toContainText('moves')
      await expect(rows(page)).toHaveCount(2)
      release()
    })
  }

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
    const read = api.sent('GET', /^\/executions$/).filter((c) => c.query.limit === '200').length
    await expect.poll(() => api.sent('GET', /^\/executions$/).filter((c) => c.query.limit === '200').length).toBeGreaterThan(read + 1)
    await expect(panel).toBeVisible()
  })
})

test.describe('an address the console used to have', () => {
  for (const [was, now] of [
    ['', ''],
    ['?tab=errors&job=j-1', '&view=errors&job=j-1'],
    ['?jobs=failed', '&view=jobs&jstate=failed'],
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
  await filterBy(page, 'State', /Failed/)
  await expect.poll(() => asked(api).at(-1)!.state).toBe('failed')
  mend()
  const refused = page.waitForResponse((r) => r.url().includes('state=failed'))
  await page.getByRole('button', { name: 'Clear State' }).click()
  release()
  expect((await refused).status()).toBe(422)
  await expect(rows(page)).toHaveCount(3)
  await expect(page.getByText('not one of the known ones')).toBeHidden()
})
