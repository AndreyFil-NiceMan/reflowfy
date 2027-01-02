import type { Page } from '@playwright/test'
import { ago, errorGroup, execution, history, jobRow, stats, type FakeApi } from '../../fake/api'
import { expect, open, test } from '../fixtures'

type Run = ReturnType<typeof execution>
type Stats = ReturnType<typeof stats>

const RUN = 'e-run-0001'
const FAILED = 'e-done-0002'
const JOBS = /^\/executions\/[^/]+\/jobs$/
const panel = (page: Page, name = 'orders_sync') => page.getByRole('dialog', { name, exact: true })
/** The tab on the screen: the one it takes the place of fades out, inert. */
const shown = (page: Page) => panel(page).locator('[role=tabpanel]:not([inert])')
const rows = (page: Page) => shown(page).getByRole('row').filter({ has: page.getByRole('cell') })
/** Opens a column's filter: its menu. */
async function filterBy(page: Page, column: string) {
  await shown(page).getByRole('button', { name: new RegExp(`^Filter by ${column}`) }).click()
  return page.getByRole('dialog', { name: `Filter by ${column}` })
}
const ids = (page: Page) => rows(page).getByRole('button')
const jobPanel = (page: Page) => page.getByRole('dialog', { name: /^Job / })

function run(api: FakeApi, over: Partial<Run> = {}, more: Partial<Stats> = {}, at = 0) {
  const e = api.db.executions[at]
  Object.assign(e, over)
  api.db.stats.set(e.execution_id, stats(e, more))
  return e
}

test.describe('Jobs', () => {
  /** 45 jobs: 40 completed, then 5 failed. */
  function manyJobs(api: FakeApi) {
    run(api, { state: 'failed', total_jobs: 45, jobs_dispatched: 45, jobs_completed: 40, jobs_failed: 5, completed_at: ago(1) })
    api.db.jobs.set(RUN, Array.from({ length: 45 }, (_, i) => jobRow({ job_id: `j-${String(i).padStart(2, '0')}`, state: i < 40 ? 'completed' : 'failed', batch_number: i < 20 ? 0 : 1 })))
  }

  test('are listed 20 at a time, oldest first, and the page is in the address', async ({ page, api, server }) => {
    manyJobs(api)
    await open(page, `/executions?run=${RUN}&view=jobs`, server)
    await expect(rows(page)).toHaveCount(20)
    await expect(rows(page).first()).toContainText('j-00batch 0')
    await expect(shown(page)).toContainText('1–20 of 45 · oldest first')
    await expect(shown(page).getByRole('button', { name: 'Previous page' })).toBeDisabled()
    await shown(page).getByRole('button', { name: 'Next page' }).click()
    await expect(rows(page).first()).toContainText('j-20batch 1')
    await expect(page).toHaveURL(/view=jobs&jp=2$/)
    await page.reload()
    await expect(shown(page)).toContainText('Page 2 of 3')
    await shown(page).getByRole('button', { name: 'Next page' }).click()
    await expect(shown(page)).toContainText('41–45 of 45 · oldest first')
    await expect(shown(page).getByRole('button', { name: 'Next page' })).toBeDisabled()
    // The count is known, so the line above is there before the page is asked for.
    await expect(rows(page).first()).toContainText('j-40')
    expect(api.sent('GET', JOBS).at(-1)!.query).toEqual({ offset: '40', limit: '20', compact: 'true' })
    await shown(page).getByRole('button', { name: 'Previous page' }).click()
    await expect(rows(page).first()).toContainText('j-20')
  })

  test('are narrowed to one state, from the first page again', async ({ page, api, server }) => {
    manyJobs(api)
    await open(page, `/executions?run=${RUN}&view=jobs&jp=3`, server)
    const menu = await filterBy(page, 'state')
    await expect(menu.locator('label')).toHaveText(['Completed40', 'Failed5'])
    await menu.getByRole('checkbox', { name: /Failed/ }).click()
    await expect(rows(page)).toHaveCount(5)
    await expect(page).toHaveURL(/view=jobs&jstate=failed$/)
    await expect(shown(page)).toContainText('1–5 of 5')
    // The last page had five rows too, and the count is known before the jobs are asked for.
    await expect.poll(() => api.sent('GET', JOBS).at(-1)!.query).toMatchObject({ state: 'failed', offset: '0' })
    await menu.getByRole('checkbox', { name: /Completed/ }).click()
    await expect.poll(() => api.sent('GET', JOBS).at(-1)!.query.state).toBe('completed,failed')
    await expect(shown(page)).toContainText('State: Completed, Failed')
    await menu.getByRole('button', { name: 'Clear this filter' }).click()
    await expect(rows(page)).toHaveCount(20)
    await expect(page).toHaveURL(/view=jobs$/)
  })

  test('a page past the end is the last one there is', async ({ page, api, server }) => {
    manyJobs(api)
    await open(page, `/executions?run=${RUN}&view=jobs&jstate=failed&jp=14`, server)
    await expect(rows(page)).toHaveCount(5)
    await expect(shown(page)).toContainText('Page 1 of 1')
    // And one that is no number is the first.
    await open(page, `/executions?run=${RUN}&view=jobs&jp=two`, server)
    await expect(shown(page)).toContainText('Page 1 of 3')
  })

  /** Six jobs that differ in all a list is filtered and sorted by. */
  function variedJobs(api: FakeApi) {
    run(api, { state: 'failed', total_jobs: 6, jobs_dispatched: 6, jobs_completed: 2, jobs_failed: 3, completed_at: ago(1) }, { jobs_cancelled: 1, jobs_pending: 0, jobs_running: 0 })
    const failed = (job_id: string, type: string | null, secs: number, read: number) =>
      jobRow({ job_id, state: 'failed', batch_number: 2, error_message: 'it broke', stats: { records_input: read, duration_seconds: secs, ...(type && { error_type: type }) } })
    api.db.jobs.set(RUN, [
      jobRow({ job_id: 'aa1', stats: { records_input: 30, duration_seconds: 4 } }),
      failed('aa2', 'KeyError', 1, 50),
      failed('bb3', 'TimeoutError', 9, 10),
      failed('bb4', null, 2, 20),
      jobRow({ job_id: 'cc5', batch_number: 2, stats: { records_input: 40, duration_seconds: 7 } }),
      jobRow({ job_id: 'cc6', state: 'cancelled', attempts: 0, stats: undefined }),
    ])
  }

  test('are filtered by error type, and by ID or batch, over all of them', async ({ page, api, server }) => {
    variedJobs(api)
    await open(page, `/executions?run=${RUN}&view=jobs`, server)
    const errors = await filterBy(page, 'error')
    await expect(errors.locator('label')).toHaveText(['KeyError1', 'Stored without a type1', 'TimeoutError1'])
    await errors.getByRole('checkbox', { name: /TimeoutError/ }).click()
    await errors.getByRole('checkbox', { name: /Stored without/ }).click()
    await expect(ids(page)).toHaveText(['bb3', 'bb4'])
    expect(api.sent('GET', JOBS).at(-1)!.errorTypes).toEqual(['TimeoutError', ''])
    await expect(page).toHaveURL(/jerr=TimeoutError%2C-$/)
    await expect(shown(page).getByRole('group', { name: 'Filters' })).toContainText('2 jobs')
    await page.keyboard.press('Escape')
    // The states count the jobs with these errors.
    await expect((await filterBy(page, 'state')).locator('label')).toHaveText(['Completed0', 'Failed2', 'Cancelled0'])
    await page.keyboard.press('Escape')
    const job = await filterBy(page, 'job')
    await job.getByRole('textbox', { name: 'Job ID or batch number' }).fill('aa')
    await expect(shown(page)).toContainText('No jobs match these filters')
    await page.keyboard.press('Escape')
    await shown(page).getByRole('button', { name: 'Clear Error' }).click()
    await expect(ids(page)).toHaveText(['aa1', 'aa2'])
    await (await filterBy(page, 'job')).getByRole('textbox').fill('2')
    await expect(ids(page)).toHaveText(['aa2', 'bb3', 'bb4', 'cc5'])
    await page.keyboard.press('Escape')
    await page.reload()
    await expect(ids(page)).toHaveCount(4)
    await (await filterBy(page, 'job')).getByRole('button', { name: 'Clear this filter' }).click()
    await expect(ids(page)).toHaveCount(6)
    await page.keyboard.press('Escape')
    const again = await filterBy(page, 'error')
    await again.getByRole('checkbox', { name: /KeyError/ }).click()
    await expect(ids(page)).toHaveText(['aa2'])
    await again.getByRole('button', { name: 'Clear this filter' }).click()
    await expect(ids(page)).toHaveCount(6)
    await open(page, `/executions?run=${RUN}&view=jobs&jid=zz`, server)
    await shown(page).getByRole('button', { name: 'Clear all filters' }).click()
    await expect(ids(page)).toHaveCount(6)
  })

  test('of a cancelled run go on running where they were, and one that was stopped says why', async ({ page, api, server }) => {
    const reason = 'The execution ended while this job waited for its record rate limit; the rest of its records were not sent'
    run(api, { state: 'cancelled', total_jobs: 10, jobs_dispatched: 6, jobs_completed: 2, jobs_failed: 0, completed_at: ago(1) }, { jobs_cancelled: 5, jobs_pending: 0, jobs_running: 3 })
    api.db.jobs.set(RUN, [jobRow({ job_id: 'cc6', state: 'cancelled', error_message: reason, stats: { records_input: 60, records_output: 10 } })])
    await open(page, `/executions?run=${RUN}`, server)
    await expect(shown(page)).toContainText('Running 3')
    // The list is read again, and does not count them; /stats, which does, is not.
    const back = api.fail('GET', /\/stats$/, 502)
    const reads = api.sent('GET', /^\/executions$/).length
    await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')))
    await expect.poll(() => api.sent('GET', /^\/executions$/).length).toBeGreaterThan(reads)
    await expect.poll(() => api.sent('GET', /^\/executions$/).length).toBeGreaterThan(reads + 1)
    await expect(shown(page)).toContainText('Running 3')
    await expect(shown(page)).toContainText('Cancelled 5')
    back()
    // With the panel closed nothing says when they end.
    await page.keyboard.press('Escape')
    await expect(page.getByRole('img', { name: '2 completed, 8 cancelled' })).toBeVisible()
    await open(page, `/executions?run=${RUN}&view=jobs`, server)
    await expect(shown(page).locator('tbody tr')).toContainText(reason)
    await ids(page).first().click()
    await expect(page.locator('.job-outcome')).toContainText(reason)
    await expect(page.locator('.job-error')).toHaveCount(0)
  })

  test('keep the places of the error types in the open menu when one is ticked', async ({ page, api, server }) => {
    run(api, { state: 'failed', total_jobs: 4, jobs_dispatched: 4, jobs_completed: 0, jobs_failed: 4, completed_at: ago(1) })
    api.db.jobs.set(RUN, ['TimeoutError', 'KeyError', 'TimeoutError', 'ValueError'].map((error_type, i) => jobRow({ job_id: `j-${i}`, state: 'failed', error_message: 'it broke', stats: { error_type } })))
    await open(page, `/executions?run=${RUN}&view=jobs&jerr=GoneError`, server)
    const labels = (await filterBy(page, 'error')).locator('label')
    // One the address asks for, but no job has, is last.
    await expect(labels).toHaveText(['TimeoutError2', 'KeyError1', 'ValueError1', 'GoneError0'])
    await labels.nth(2).click()
    await expect(ids(page)).toHaveText(['j-3'])
    await expect(labels).toHaveText(['TimeoutError2', 'KeyError1', 'ValueError1', 'GoneError0'])
  })

  test('are sorted from the arrows of the columns, those without the value last', async ({ page, api, server }) => {
    variedJobs(api)
    await open(page, `/executions?run=${RUN}&view=jobs`, server)
    const arrow = (name: string) => shown(page).getByRole('button', { name, exact: true })
    await arrow('Sort by time taken, slowest first').click()
    await expect(ids(page)).toHaveText(['bb3', 'cc5', 'aa1', 'bb4', 'aa2', 'cc6'])
    await expect(shown(page)).toContainText('1–6 of 6 · slowest first')
    await expect(shown(page).getByRole('columnheader', { name: 'Took' })).toHaveAttribute('aria-sort', 'descending')
    await expect(page).toHaveURL(/jsort=duration&jorder=desc$/)
    await arrow('Sort by time taken, fastest first').click()
    await expect(ids(page)).toHaveText(['aa2', 'bb4', 'aa1', 'cc5', 'bb3', 'cc6'])
    await arrow('Sort by records read, most records first').click()
    await expect(ids(page)).toHaveText(['aa2', 'cc5', 'aa1', 'bb4', 'bb3', 'cc6'])
    await arrow('Sort by creation, newest first').click()
    await expect(ids(page)).toHaveText(['cc6', 'cc5', 'bb4', 'bb3', 'aa2', 'aa1'])
    await arrow('Sort by creation, oldest first').click()
    await expect(page).toHaveURL(/view=jobs$/)
    // Closing the run leaves none of it in the address.
    await arrow('Sort by time taken, slowest first').click()
    await expect(page).toHaveURL(/jsort/)
    await panel(page).getByRole('button', { name: 'Close' }).click()
    await expect(page).toHaveURL(/\/executions$/)
  })

  test('that could not be counted are not shown as if they were', async ({ page, api, server }) => {
    variedJobs(api)
    const mend = api.fail('GET', /\/jobs\/counts$/, 502, { error: 'The manager is unavailable' })
    await open(page, `/executions?run=${RUN}&view=jobs&jerr=KeyError`, server)
    await expect(shown(page)).toContainText('The jobs could not be read')
    mend()
    await shown(page).getByRole('button', { name: 'Try again' }).click()
    await expect(ids(page)).toHaveText(['aa2'])
  })

  test('in one state are counted by the manager while the run has not said how many it has', async ({ page, api, server }) => {
    run(api, { state: 'running', total_jobs: 2, jobs_dispatched: 2, jobs_completed: 1, completed_at: null })
    api.db.jobs.set(RUN, [jobRow({ job_id: 'aa1' }), jobRow({ job_id: 'aa2', state: 'running', completed_at: null })])
    api.fail('GET', /\/stats$/, 502, { error: 'The manager is unavailable' })
    await open(page, `/executions?run=${RUN}&view=jobs&jstate=running`, server)
    await expect(ids(page)).toHaveText(['aa2'])
    await expect(shown(page)).toContainText('1–1 of 1')
    await expect(shown(page).getByRole('group', { name: 'Filters' })).toContainText('1 job')
  })

  test('without an error have none to filter by', async ({ page, api, server }) => {
    run(api, { state: 'completed', total_jobs: 1, jobs_dispatched: 1, jobs_completed: 1, completed_at: ago(1) })
    api.db.jobs.set(RUN, [jobRow({ job_id: 'aa1' })])
    await open(page, `/executions?run=${RUN}&view=jobs`, server)
    await expect(await filterBy(page, 'error')).toContainText('No job here has an error.')
  })

  test('of a cancelled run are filtered by the error of a retry that was cancelled', async ({ page, api, server }) => {
    run(api, { state: 'cancelled', total_jobs: 2, jobs_dispatched: 2, jobs_completed: 1, completed_at: ago(1) })
    api.db.jobs.set(RUN, [jobRow({ job_id: 'aa1' }), jobRow({ job_id: 'aa2', state: 'cancelled', error_message: 'KeyError: x', stats: { error_type: 'KeyError' } })])
    await open(page, `/executions?run=${RUN}&view=jobs`, server)
    await (await filterBy(page, 'error')).getByRole('checkbox', { name: /KeyError/ }).click()
    await expect(ids(page)).toHaveText(['aa2'])
  })

  test('do not say there is no error while that is not known', async ({ page, api, server }) => {
    variedJobs(api)
    const mend = api.fail('GET', /\/jobs\/counts$/, 502, { error: 'The manager is unavailable' })
    const release = server.hold('GET', /\/jobs\/counts$/)
    await open(page, `/executions?run=${RUN}&view=jobs`, server)
    const menu = await filterBy(page, 'error')
    await expect(menu).toHaveText('Reading…')
    release()
    await expect(menu).toContainText('The errors could not be read.')
    await expect(ids(page)).toHaveCount(6)
    mend()
    await menu.getByRole('button', { name: 'Try again' }).click()
    await expect(menu.locator('label')).toHaveCount(3)
  })

  test('an address with a state there is not lists every job, and one named twice counts once', async ({ page, api, server }) => {
    manyJobs(api)
    await open(page, `/executions?run=${RUN}&view=jobs&jstate=failed.`, server)
    await expect(shown(page)).toContainText('1–20 of 45')
    await open(page, `/executions?run=${RUN}&view=jobs&jstate=failed,failed`, server)
    await expect(shown(page)).toContainText('1–5 of 5')
  })

  test('their states leave the filters of the page under the run as they were', async ({ page, api, server }) => {
    manyJobs(api)
    await open(page, '/executions?jobs=failed', server)
    await page.getByRole('row').filter({ hasText: 'orders_sync' }).first().getByRole('cell').first().click()
    await shown(page).getByRole('button', { name: /See jobs/ }).click()
    const menu = await filterBy(page, 'state')
    await menu.getByRole('checkbox', { name: /Completed/ }).click()
    await expect(page).toHaveURL(/\?jobs=failed&run=e-run-0001&view=jobs&jstate=completed$/)
  })

  test('each says what it moved, how long it took and what went wrong', async ({ page, api, server }) => {
    run(api, { total_jobs: 9, jobs_completed: 4 })
    api.db.jobs.set(RUN, [
      jobRow({ job_id: 'j-ok', stats: { records_input: 1500, records_output: 1490, duration_seconds: 1.25 } }),
      jobRow({ job_id: 'j-skip', stats: { records_input: 5, records_output: 2, records_skipped: 3 }, dispatched_at: '2026-12-01T10:00:00', completed_at: '2026-12-01T10:01:05' }),
      jobRow({ job_id: 'j-bad', state: 'failed', stats: { records_input: 5, error_type: 'KeyError', duration_seconds: 0.02 }, error_message: "KeyError: 'id'" }),
      jobRow({ job_id: 'j-old', state: 'failed', stats: undefined, error_message: 'httpx.ConnectError: refused\nmore' }),
      jobRow({ job_id: 'j-words', state: 'failed', error_message: 'it broke' }),
      jobRow({ job_id: 'j-now', state: 'running', completed_at: null }),
      jobRow({ job_id: 'j-wait', state: 'pending', attempts: 0, dispatched_at: null, completed_at: null }),
      jobRow({ job_id: 'j-stop', state: 'cancelled', attempts: 0 }),
      jobRow({ job_id: 'j-dup', state: 'deduplicated' }),
    ])
    await open(page, `/executions?run=${RUN}&view=jobs`, server)
    await expect(rows(page)).toHaveCount(9)
    const cells = (id: string) => rows(page).filter({ has: page.getByRole('button', { name: id, exact: true }) }).getByRole('cell')
    await expect(cells('j-ok')).toHaveText(['j-okbatch 0', 'Completed', '1,500 → 1,490', '1s', ''])
    await expect(cells('j-skip')).toHaveText(['j-skipbatch 0', 'Completed', '5 → 2', '1m 05s', '3 skipped'])
    await expect(cells('j-bad')).toHaveText(['j-badbatch 0', 'Failed', '5 → 0', '20 ms', 'KeyError'])
    await expect(cells('j-old').last()).toHaveText('ConnectError')
    await expect(cells('j-words').last()).toHaveText('Error')
    await expect(cells('j-now')).toHaveText(['j-nowbatch 0', 'Running', '—', 'running', ''])
    await expect(cells('j-wait')).toHaveText(['j-waitbatch 0', 'Pending', '—', '—', ''])
    await expect(cells('j-stop').nth(3)).toHaveText('—')
    await expect(cells('j-dup').nth(1)).toHaveText('Deduplicated')
  })

  test('one opens over the run from its row or its ID, and closing it leaves the run', async ({ page, api, server }) => {
    manyJobs(api)
    await open(page, `/executions?run=${RUN}&view=jobs`, server)
    await rows(page).nth(1).getByRole('cell').nth(1).click()
    await expect(jobPanel(page)).toContainText('orders_sync · batch 0')
    await expect(page).toHaveURL(/job=j-01$/)
    await jobPanel(page).getByRole('button', { name: 'Close' }).click()
    await expect(jobPanel(page)).toBeHidden()
    await expect(page).toHaveURL(/view=jobs$/)
    await rows(page).nth(2).getByRole('button', { name: 'j-02' }).press('Enter')
    await expect(page.getByRole('dialog', { name: 'Job j-02' })).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(jobPanel(page)).toBeHidden()
    await expect(panel(page)).toBeVisible()
  })

  test('a job of another page is read on its own, again until it has ended', async ({ page, api, server }) => {
    await page.clock.install()
    manyJobs(api)
    const far = jobRow({ job_id: 'j-far', state: 'running', batch_number: 7, completed_at: null })
    api.db.jobs.get(RUN)!.push(far)
    await open(page, `/executions?run=${RUN}&job=j-far`, server)
    await expect(jobPanel(page)).toContainText('orders_sync · batch 7')
    await expect(jobPanel(page)).toContainText('Running')
    Object.assign(far, { state: 'completed', completed_at: ago(0) })
    await page.clock.runFor(3_100)
    await expect(jobPanel(page)).toContainText('Completed')
    const one = () => api.sent('GET', /\/jobs\/j-far$/).length
    const read = one()
    await page.clock.runFor(10_000)
    expect(one()).toBe(read)
  })

  test('a job that is not there is said to be missing', async ({ page, api, server }) => {
    manyJobs(api)
    const release = server.hold('GET', /\/jobs\/j-none$/)
    await open(page, `/executions?run=${RUN}&job=j-none`, server)
    await expect(jobPanel(page).getByLabel('Loading')).toBeVisible()
    release()
    await expect(jobPanel(page)).toContainText('The job could not be read')
    await expect(jobPanel(page)).toContainText(`Execution '${RUN}' has no job 'j-none'`)
  })

  test('say when they are loading, and when they could not be read', async ({ page, api, server }) => {
    manyJobs(api)
    const mend = api.fail('GET', JOBS, 502, { error: 'The manager is unavailable' })
    const release = server.hold('GET', JOBS)
    await open(page, `/executions?run=${RUN}&view=jobs`, server)
    await expect(shown(page).getByLabel('Loading')).toBeVisible()
    release()
    await expect(shown(page)).toContainText('The jobs could not be read')
    await expect(shown(page)).toContainText('The manager is unavailable')
    mend()
    await shown(page).getByRole('button', { name: 'Try again' }).click()
    await expect(rows(page)).toHaveCount(20)
  })

  for (const [name, over, said] of [
    ['while the run is planned', { state: 'running', plan_complete: false }, /No jobs planned yet.*Jobs appear here as they are saved/],
    ['when the source had nothing', { state: 'completed' }, /This run has no jobs.*planning created none/],
    ['when planning failed', { state: 'failed', plan_complete: false }, /Planning did not finish.*none was saved/],
  ] as const) {
    test(`are none ${name}`, async ({ page, api, server }) => {
      run(api, { total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, ...over })
      await open(page, `/executions?run=${RUN}&view=jobs`, server)
      await expect(shown(page)).toContainText(said)
    })
  }

  test('are none in a state no job is in', async ({ page, server }) => {
    await open(page, `/executions?run=${RUN}&view=jobs&jstate=failed`, server)
    await expect(shown(page)).toContainText('No jobs match these filters')
  })

  test('are read again when their number changes', async ({ page, api, server }) => {
    const e = run(api, { total_jobs: 2, jobs_dispatched: 2, jobs_completed: 1 })
    api.db.jobs.set(RUN, [jobRow({ job_id: 'j-1' }), jobRow({ job_id: 'j-2', state: 'running', completed_at: null })])
    await open(page, `/executions?run=${RUN}&view=jobs`, server)
    await expect(rows(page).nth(1)).toContainText('Running')
    api.db.jobs.get(RUN)![1].state = 'completed'
    await expect.poll(() => api.streams!.some((s) => s.open && s.execution === RUN)).toBe(true)
    Object.assign(e, { state: 'completed', jobs_completed: 2, completed_at: ago(0) })
    api.db.stats.set(RUN, stats(e))
    api.streams!.find((s) => s.open && s.execution === RUN)!.send('execution', stats(e))
    await expect(rows(page).nth(1)).toContainText('Completed')
  })

  const told = async (api: FakeApi, e: Run, over: Partial<Run>) => {
    await expect.poll(() => api.streams!.some((s) => s.open && s.execution === RUN)).toBe(true)
    Object.assign(e, over)
    api.db.stats.set(RUN, stats(e))
    api.streams!.find((s) => s.open && s.execution === RUN)!.send('execution', stats(e))
  }
  const failedJob = (job_id: string, duration_seconds: number) => jobRow({ job_id, state: 'failed', error_message: 'KeyError: x', stats: { error_type: 'KeyError', duration_seconds } })

  test('are read again when as many failed anew in a retry', async ({ page, api, server }) => {
    const e = run(api, { state: 'failed', total_jobs: 2, jobs_dispatched: 2, jobs_completed: 0, jobs_failed: 2, completed_at: ago(5) })
    api.db.jobs.set(RUN, [failedJob('j-1', 0.151), failedJob('j-2', 0.061)])
    await open(page, `/executions?run=${RUN}&view=jobs&jstate=failed&jsort=duration&jorder=desc`, server)
    await expect(rows(page).first()).toContainText('151 ms')
    api.db.jobs.set(RUN, [failedJob('j-1', 0.066), failedJob('j-2', 0.142)])
    await told(api, e, { completed_at: ago(0), idle_periods: [{ ended_at: ago(5), reopened_at: ago(1) }] })
    await expect(rows(page).first()).toContainText('142 ms', { timeout: 10_000 })
    await expect(rows(page).nth(1)).toContainText('66 ms')
  })

  test('are not said to be more than are listed while the run goes on', async ({ page, api, server }) => {
    const e = run(api, { total_jobs: 40, jobs_dispatched: 40, jobs_completed: 4, jobs_failed: 2 })
    api.db.jobs.set(RUN, [failedJob('j-1', 2), failedJob('j-2', 1)])
    await open(page, `/executions?run=${RUN}&view=jobs&jstate=failed&jsort=duration&jorder=desc`, server)
    await expect(shown(page)).toContainText('1–2 of 2')
    const release = server.hold('GET', JOBS)
    await told(api, e, { jobs_failed: 17 })
    await expect(panel(page).getByRole('tab', { name: 'Errors 17' })).toBeVisible()
    await expect(rows(page)).toHaveCount(2)
    await expect(shown(page)).toContainText('1–2 of 2')
    release()
  })

  test('of an error are counted with each page that is read', async ({ page, api, server }) => {
    run(api, { total_jobs: 90, jobs_dispatched: 90, jobs_completed: 4, jobs_failed: 25 })
    const failing = (n: number) => api.db.jobs.set(RUN, Array.from({ length: n }, (_, i) => failedJob(`j-${i}`, i + 1)))
    failing(25)
    await open(page, `/executions?run=${RUN}&view=jobs&jerr=KeyError`, server)
    await expect(shown(page)).toContainText('1–20 of 25')
    failing(30)
    await shown(page).getByRole('button', { name: 'Sort by time taken, slowest first' }).click()
    await expect(rows(page).first()).toContainText('j-29')
    // With the page, not when a list that looks at every job is next due.
    await expect(shown(page)).toContainText('1–20 of 30', { timeout: 1_500 })
    await expect((await filterBy(page, 'state')).locator('label', { hasText: 'Failed' })).toHaveText('Failed30')
    await page.keyboard.press('Escape')
    // The count stays while the next page is read.
    const release = server.hold('GET', JOBS)
    await shown(page).getByRole('button', { name: 'Next page' }).click()
    await expect(shown(page)).toContainText('21–30 of 30')
    release()
    await expect(rows(page)).toHaveCount(10)
  })
})

test.describe('Errors', () => {
  test('of the try before are not shown, nor offered for a retry, once jobs are retried', async ({ page, api, server }) => {
    const e = run(api, { state: 'failed', total_jobs: 9, jobs_dispatched: 9, jobs_completed: 0, jobs_failed: 9, completed_at: ago(1) })
    api.db.errors.set(RUN, [errorGroup({ count: 9 })])
    await open(page, `/executions?run=${RUN}&view=errors`, server)
    await expect(shown(page).getByRole('button', { name: 'Retry these 9' })).toBeVisible()
    await expect.poll(() => api.streams!.some((s) => s.open && s.execution === RUN)).toBe(true)
    const release = server.hold('GET', /\/errors$/)
    api.db.errors.set(RUN, [errorGroup({ count: 5 })])
    for (const jobs_failed of [0, 5]) {
      Object.assign(e, { state: 'running', jobs_failed, completed_at: null, idle_periods: [{ ended_at: ago(1), reopened_at: ago(0) }] })
      api.db.stats.set(RUN, stats(e))
      api.streams!.find((s) => s.open && s.execution === RUN)!.send('execution', stats(e))
      await expect(panel(page).getByRole('tab', { name: jobs_failed ? 'Errors 5' : 'Errors', exact: true })).toBeVisible()
    }
    await expect(shown(page).getByRole('button', { name: /Retry these/ })).toHaveCount(0)
    release()
    await expect(shown(page).getByRole('button', { name: 'Retry these 5' })).toBeVisible()
  })

  test('are grouped by type, with a way to a sample and to the failed jobs', async ({ page, api, server }) => {
    api.db.errors.set(FAILED, [
      errorGroup({ count: 1, error_type: 'PermanentDestinationError', sample_error_message: 'reflowfy.destinations.base.PermanentDestinationError: HTTP 404 Not Found' }),
      errorGroup({ count: 1200, error_type: 'DestinationError', sample_job_id: 'j-f2' }),
      // Stored before the type was kept: it is read off the message.
      errorGroup({ count: 2, error_type: null, sample_error_message: 'OSError: disk full', sample_job_id: '' }),
      errorGroup({ count: 3, error_type: 'Strange', sample_error_message: null }),
    ])
    api.db.jobs.set(FAILED, [jobRow({ job_id: 'j-f2', execution_id: FAILED, state: 'failed', error_message: 'DestinationError: HTTP 503', stats: { error_type: 'DestinationError' } })])
    await open(page, `/executions?run=${FAILED}&view=errors`, server)
    const group = (name: string) => shown(page).getByRole('region', { name })
    await expect(group('PermanentDestinationError')).toContainText('never retried by job_retry')
    await expect(group('PermanentDestinationError')).toContainText('1 job · first 21 min ago · last 20 min ago')
    await expect(group('PermanentDestinationError')).toContainText('HTTP 404 Not Found')
    const many = shown(page).locator('section').nth(1)
    await expect(many).toContainText('1,200 jobs')
    await expect(many).not.toContainText('never retried')
    await expect(group('OSError')).toContainText('disk full')
    await expect(group('OSError').getByRole('button', { name: 'Open a sample job' })).toBeHidden()
    await expect(group('Strange')).toContainText('No message')
    expect(api.sent('GET', /^\/executions\/.*\/errors$/)[0].query).toEqual({ group: 'error_type' })

    await many.getByRole('button', { name: 'Open a sample job' }).click()
    await expect(page.getByRole('dialog', { name: 'Job j-f2' })).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(jobPanel(page)).toBeHidden()
    await many.getByRole('button', { name: 'List these jobs' }).click()
    await expect(page).toHaveURL(/view=jobs&jstate=failed&jerr=DestinationError$/)
    await expect(rows(page)).toHaveCount(1)
  })

  test('a sample job that is retried meanwhile is followed to its end', async ({ page, api, server }) => {
    const e = run(api, { state: 'failed', total_jobs: 1, jobs_dispatched: 1, jobs_completed: 0, jobs_failed: 1, completed_at: ago(1) })
    const job = jobRow({ job_id: 'aa1', state: 'failed', error_message: 'KeyError: x', stats: { error_type: 'KeyError' } })
    api.db.jobs.set(RUN, [job])
    api.db.errors.set(RUN, [errorGroup({ error_type: 'KeyError', sample_job_id: 'aa1' })])
    await open(page, `/executions?run=${RUN}&view=errors`, server)
    await shown(page).getByRole('button', { name: 'Open a sample job' }).click()
    await expect(jobPanel(page).locator('[data-state=failed]').first()).toBeVisible()
    await expect.poll(() => api.streams!.some((s) => s.open && s.execution === RUN)).toBe(true)
    // Someone else retries it: it runs again and ends well.
    Object.assign(job, { state: 'completed', error_message: null, stats: { records_input: 5 } })
    Object.assign(e, { state: 'completed', jobs_completed: 1, jobs_failed: 0, completed_at: ago(0) })
    api.db.stats.set(RUN, stats(e))
    api.streams!.find((s) => s.open && s.execution === RUN)!.send('execution', stats(e))
    await expect(jobPanel(page).locator('[data-state=completed]').first()).toBeVisible()
    await expect(jobPanel(page).locator('[data-state=failed]')).toHaveCount(0)
  })

  test('of a paused run are not retried from here', async ({ page, api, server }) => {
    run(api, { state: 'paused', jobs_failed: 2 })
    api.db.errors.set(RUN, [errorGroup({ count: 2 })])
    await open(page, `/executions?run=${RUN}&view=errors`, server)
    await expect(shown(page).getByRole('button', { name: 'List these jobs' })).toBeVisible()
    await expect(shown(page).getByRole('button', { name: /^Retry/ })).toHaveCount(0)
  })

  test('are none when no job failed', async ({ page, server }) => {
    await open(page, `/executions?run=${RUN}&view=errors`, server)
    await expect(shown(page)).toContainText('No failed jobs')
    await expect(shown(page)).toContainText('Every job of this execution that finished, finished without an error.')
  })

  test('say when they are loading, and are read again when asked', async ({ page, api, server }) => {
    const mend = api.fail('GET', /\/errors$/, 502)
    const release = server.hold('GET', /\/errors$/)
    await open(page, `/executions?run=${FAILED}&view=errors`, server)
    await expect(shown(page).getByLabel('Loading')).toBeVisible()
    release()
    await expect(shown(page)).toContainText('The errors could not be read')
    mend()
    await shown(page).getByRole('button', { name: 'Try again' }).click()
    await expect(shown(page).getByRole('region', { name: 'DestinationError' })).toBeVisible()
  })
})

test.describe('Child runs', () => {
  const child = (i: number, over = {}) => ({ execution_id: `c-${i}`, pipeline_name: 'enrich_users', status: 'started' as const, state: 'completed' as const, records: 20, depth: 2, params: {}, error: null, ...over })

  test('show the parent, this run and what it started, each with its state', async ({ page, api, server }) => {
    run(
      api,
      { parent_execution_id: 'e-old-0003', depth: 1, triggered_by: 'pipeline_start' },
      {
        child_pipelines: {
          counts: { started: 1, pending: 1, failed: 2 },
          runs: [
            child(1, { execution_id: FAILED, pipeline_name: 'orders_sync', state: 'failed', records: 1 }),
            child(2, { status: 'pending', state: null }),
            child(3, { status: 'failed', state: null, records: null, error: "Pipeline 'enrich_users' not found" }),
            child(4, { status: 'failed', state: null, error: null }),
          ],
        },
      },
    )
    await open(page, `/executions?run=${RUN}&view=lineage`, server)
    await expect(panel(page).getByRole('tab', { name: 'Child runs 5' })).toBeVisible()
    const nodes = shown(page).locator('.lineage-node')
    await expect(nodes).toHaveCount(6)
    await expect(nodes.nth(0)).toContainText('enrich_usersParent · depth 0Completed')
    await expect(nodes.nth(1)).toContainText('orders_syncThis execution · depth 1Running')
    await expect(nodes.nth(2)).toContainText('1 record pushed · depth 2 · e-done-0Failed')
    await expect(nodes.nth(3)).toContainText('20 records pushed · depth 2 · c-2 · waiting for the start pollerNot started')
    await expect(nodes.nth(3).getByRole('link')).toHaveCount(0)
    await expect(nodes.nth(4)).toContainText("parameters only · depth 2 · c-3 · could not start: Pipeline 'enrich_users' not foundStart failed")
    await expect(nodes.nth(5)).toContainText('could not start: no reason was kept')
    await expect(shown(page)).toContainText('4 child runs · 2 could not start')

    // A child opens on the same tab's panel, and Back returns.
    await nodes.nth(2).getByRole('link', { name: 'orders_sync' }).click()
    await expect(page).toHaveURL(new RegExp(`run=${FAILED}$`))
    await page.goBack()
    await nodes.nth(0).getByRole('link', { name: 'enrich_users' }).click()
    await expect(panel(page, 'enrich_users')).toBeVisible()
  })

  test('that Postgres has deleted are not said to have never started', async ({ page, api, server }) => {
    run(api, {}, { child_pipelines: { counts: { started: 2 }, runs: [child(1, { state: null }), child(2)] } })
    await open(page, `/executions?run=${RUN}&view=lineage`, server)
    const nodes = shown(page).locator('.lineage-node')
    await expect(nodes.nth(1)).toContainText('c-1 · started, and deleted since to save spaceNo longer kept')
    // There is nothing to open.
    await expect(nodes.nth(1).getByRole('link')).toHaveCount(0)
    await expect(nodes.nth(2)).toContainText('Completed')
    await expect(shown(page)).not.toContainText('Not started')
  })

  test('that Postgres has deleted show how they ended, from the history', async ({ page, api, server }) => {
    const node = { execution_id: 'c-1', parent_execution_id: RUN, parent_job_id: 'j-1', pipeline: 'enrich_users', status: 'started', state: 'completed', records: 20, depth: 2, error: null }
    api.db.history = history({ lineage: { [RUN]: [node] } })
    run(api, {}, { child_pipelines: { counts: { started: 2 }, runs: [child(1, { state: null }), child(2, { state: null })] } })
    const release = server.hold('GET', /\/lineage$/)
    await open(page, `/executions?run=${RUN}&view=lineage`, server)
    const nodes = shown(page).locator('.lineage-node')
    await expect(nodes.nth(1)).toContainText('c-1Reading…')
    release()
    await expect(nodes.nth(1)).toContainText('c-1Completed')
    await expect(nodes.nth(1).getByRole('link', { name: 'enrich_users' })).toBeVisible()
    // One the history does not have either.
    await expect(nodes.nth(2)).toContainText('No longer kept')
    expect(api.sent('GET', /\/lineage$/)).toHaveLength(1)
  })

  test('that Postgres has deleted are not said to be gone while the history cannot be read, and it is asked again', async ({ page, api, server }) => {
    const node = { execution_id: 'c-1', parent_execution_id: RUN, parent_job_id: 'j-1', pipeline: 'enrich_users', status: 'started', state: 'completed', records: 20, depth: 2, error: null }
    api.db.history = history({ lineage: { [RUN]: [node] } })
    run(api, {}, { child_pipelines: { counts: { started: 1 }, runs: [child(1, { state: null })] } })
    const mend = api.fail('GET', /\/lineage$/, 503)
    await page.clock.install()
    await open(page, `/executions?run=${RUN}&view=lineage`, server)
    const node1 = shown(page).locator('.lineage-node').nth(1)
    await expect(node1).toContainText('c-1Could not be read')
    await expect(node1.getByRole('link', { name: 'enrich_users' })).toBeVisible()
    mend()
    await page.clock.runFor(5_100)
    await expect(node1).toContainText('c-1Completed')
  })

  test('that Postgres has deleted wait for the history to say whether it is on', async ({ page, api, server }) => {
    api.db.history = history()
    run(api, {}, { child_pipelines: { counts: { started: 1 }, runs: [child(1, { state: null })] } })
    const mend = api.fail('GET', /\/analytics\/status$/, 502)
    const release = server.hold('GET', /\/analytics\/status$/)
    await page.clock.install()
    await open(page, `/executions?run=${RUN}&view=lineage`, server)
    const node1 = shown(page).locator('.lineage-node').nth(1)
    await expect(node1).toContainText('c-1Reading…')
    await expect(node1.getByRole('link')).toBeVisible()
    release()
    await expect(node1).toContainText('c-1Could not be read')
    mend()
    await page.clock.runFor(61_000)
    // It is on, and does not have the run either.
    await expect(node1).toContainText('No longer kept')
    await expect(node1.getByRole('link')).toHaveCount(0)
  })

  test('list the first of many', async ({ page, api, server }) => {
    run(api, {}, { child_pipelines: { counts: { started: 1431 }, runs: Array.from({ length: 100 }, (_, i) => child(i)) } })
    await open(page, `/executions?run=${RUN}&view=lineage`, server)
    await expect(shown(page)).toContainText('The first 100 of 1,431 child runs are listed')
    await expect(shown(page)).not.toContainText('could not start')
    await expect(shown(page).getByRole('link')).toHaveCount(100)
  })

  test('a parent that is gone is known by its ID, also while the stats are read', async ({ page, api, server }) => {
    run(api, { parent_execution_id: 'gone-0000-1', depth: 1 })
    const release = server.hold('GET', /\/stats$/)
    await open(page, `/executions?run=${RUN}&view=lineage`, server)
    await expect(shown(page).getByRole('link', { name: 'gone-000' })).toBeVisible()
    await expect(shown(page).getByLabel('Loading')).toBeVisible()
    release()
    await expect(shown(page).getByLabel('Loading')).toBeHidden()
    await expect(shown(page).locator('.lineage-node')).toHaveCount(2)
    await expect(shown(page)).not.toContainText('child runs')
  })

  test('are none for a run that started none', async ({ page, server }) => {
    await open(page, `/executions?run=${RUN}&view=lineage`, server)
    await expect(shown(page)).toContainText('No child pipelines')
    await expect(shown(page)).toContainText('start_pipeline()')
  })
})

test.describe('Configuration', () => {
  test('is the parameters as they were sent and the limits the run goes by', async ({ page, api, server }) => {
    run(api, { rate_limit: 1, record_rate_limit: 90_000 }, { runtime_params: { region: 'eu', password: '***', records: { count: 1200 } }, max_in_flight: 1 })
    await open(page, `/executions?run=${RUN}&view=params`, server)
    const params = shown(page).getByRole('region', { name: 'Runtime parameters' })
    await expect(params.locator('pre')).toHaveText(JSON.stringify({ region: 'eu', password: '***', records: { count: 1200 } }, null, 2))
    const plan = shown(page).getByRole('region', { name: 'Plan and limits' })
    await expect(plan).toContainText('ModeDistributed (Kafka + workers)')
    await expect(plan).toContainText('Job rate limit1 job / min')
    await expect(plan).toContainText('Record rate limit90,000 records / min')
    await expect(plan).toContainText('In-flight window1 job')
    await expect(plan).toContainText('Total jobs10')
    await expect(plan).toContainText('Plan completeYes')
    await expect(plan).toContainText('Checkpoints1 of 2')
  })

  test('says None for a limit that was lifted, and that an old run kept no mode', async ({ page, api, server }) => {
    run(api, { rate_limit: 0, record_rate_limit: null, mode: null, plan_complete: false }, { mode: null })
    await open(page, `/executions?run=${RUN}&view=params`, server)
    await expect(shown(page)).toContainText('ModeNot recorded')
    await expect(shown(page)).toContainText('Job rate limitNone')
    await expect(shown(page)).toContainText('Record rate limitNone')
    await expect(shown(page)).toContainText('Plan completeNo')
    await open(page, `/executions?run=${FAILED}&view=params`, server)
    await expect(shown(page)).toContainText('ModeLocal (in-process)')
  })

  test('does not guess how many jobs there are before its plan is whole', async ({ page, api, server }) => {
    run(api, { plan_complete: false })
    api.fail('GET', /\/stats$/, 502)
    await open(page, `/executions?run=${RUN}&view=params`, server)
    await expect(shown(page)).toContainText('Total jobsCould not be read')
  })
})

test.describe('Timeline', () => {
  const events = (page: Page) => shown(page).getByRole('region', { name: 'Timeline' }).getByRole('listitem')
  const hook = (page: Page) => shown(page).getByRole('region', { name: 'End hook' })
  const said = async (page: Page) => (await events(page).locator('span:last-child').allTextContents())

  test('of an open run: the hook has not run', async ({ page, api, server }) => {
    run(api, { triggered_by: 'api', started_at: ago(4), total_jobs: 1, jobs_dispatched: 1, jobs_completed: 0 })
    await open(page, `/executions?run=${RUN}&view=hooks`, server)
    await expect.poll(() => said(page)).toEqual(['Execution created (Manual / API)', 'Planning started: source split into jobs', 'Plan complete: 1 job in 2 checkpoints'])
    await expect(events(page).first().locator('.num')).toHaveText(/^\d{1,2} \w+ \d{4}, \d\d:\d\d:\d\d$/)
    await expect(hook(page)).toContainText('Hooks run once, when the execution ends. A hook error never changes the execution’s state.')
  })

  test('of a paused run whose plan is not whole', async ({ page, api, server }) => {
    run(api, { triggered_by: 'schedule', state: 'paused', plan_complete: false })
    await open(page, `/executions?run=${RUN}&view=hooks`, server)
    await expect.poll(() => said(page)).toEqual(['Execution created (Schedule)', 'Planning started: source split into jobs', 'Paused by operator'])
    await expect(events(page).last().locator('.num')).toHaveText('—')
  })

  test('of a run that ended: its hook ran', async ({ page, api, server }) => {
    run(api, { triggered_by: 'dlq', state: 'completed', total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, completed_at: ago(2), hooks_fired_at: ago(2), hooks_finished_at: ago(1) })
    await open(page, `/executions?run=${RUN}&view=hooks`, server)
    await expect.poll(() => said(page)).toEqual([
      'Execution created (DLQ)',
      'Planning started: source split into jobs',
      'Plan complete: no jobs',
      'Execution completed',
      'on_execution_complete fired',
      'Hook finished',
    ])
    await expect(hook(page)).toContainText('ResultReturned normally')
  })

  test('of a retried run: each end and each retry, and the jobs its plan made', async ({ page, api, server }) => {
    const found = { state: 'failed', total_jobs: 5, jobs_completed: 3, jobs_failed: 2, jobs_running: 0, jobs_requeued: 2, records_requeued: 0, error_type: null }
    const idle_periods = [
      { ended_at: ago(50), reopened_at: ago(40), ...found },
      { ended_at: ago(30), reopened_at: ago(20), ...found, state: 'completed', jobs_failed: 0, jobs_requeued: 0, records_requeued: 3 },
    ]
    const over = { triggered_by: null, state: 'completed' as const, created_at: ago(60), started_at: ago(59), total_jobs: 8, jobs_dispatched: 8, jobs_completed: 8, completed_at: ago(10) }
    run(api, { ...over, idle_periods })
    await open(page, `/executions?run=${RUN}&view=hooks`, server)
    await expect.poll(() => said(page)).toEqual([
      'Execution created (Manual / API)',
      'Planning started: source split into jobs',
      'Plan complete: 5 jobs in 2 checkpoints',
      'Execution failed',
      'Retried: all failed jobs',
      'Execution completed',
      'Retried: 3 failed records',
      'Execution completed',
    ])
    // When the plan was complete is not stored.
    await expect(events(page).nth(2).locator('.num')).toHaveText('—')
    await expect(events(page).nth(3)).toHaveAttribute('data-tone', 'fail')
    await expect(events(page).nth(4).locator('.num')).toHaveText(/^\d{1,2} \w+ \d{4}, \d\d:\d\d:\d\d$/)
  })

  test('of a run retried before its counts were kept: it makes up none', async ({ page, api, server }) => {
    run(api, { state: 'completed', total_jobs: 8, jobs_dispatched: 8, jobs_completed: 8, completed_at: ago(1), idle_periods: [{ ended_at: ago(5), reopened_at: ago(4) }, { ended_at: ago(3), reopened_at: ago(2), state: 'failed', total_jobs: 8, jobs_completed: 7, jobs_failed: 1, jobs_running: 0, jobs_requeued: 0, records_requeued: 0, error_type: null }] })
    await open(page, `/executions?run=${RUN}&view=hooks`, server)
    await expect.poll(async () => (await said(page)).slice(2)).toEqual(['Plan complete', 'Execution ended', 'Retried', 'Execution failed', 'Retried', 'Execution completed'])
  })

  test('of a run whose hook failed: the tab says so', async ({ page, api, server }) => {
    const e = run(api, { hooks_fired_at: ago(19), hooks_finished_at: ago(18), hook_error: 'ConnectError: refused' }, {}, 1)
    await open(page, `/executions?run=${e.execution_id}`, server)
    await expect(panel(page).getByLabel('Its hook failed')).toHaveText('!')
    await panel(page).getByRole('tab', { name: /^Timeline/ }).click()
    await expect(events(page).last()).toContainText('Hook failed: ConnectError: refused')
    await expect(events(page).filter({ hasText: 'Execution failed' })).toHaveAttribute('data-tone', 'fail')
    await expect(events(page).filter({ hasText: 'on_execution_failed fired' })).toBeVisible()
    await expect(hook(page)).toContainText('ResultConnectError: refused')
  })

  test('of a run whose hook is still running', async ({ page, api, server }) => {
    const e = run(api, { hooks_fired_at: ago(1) }, {}, 1)
    await open(page, `/executions?run=${e.execution_id}&view=hooks`, server)
    await expect(events(page).last()).toContainText('on_execution_failed fired')
    await expect(hook(page)).toContainText('Finished—')
    await expect(hook(page)).toContainText('ResultStill running')
  })

  for (const [hooks, text] of [
    [[], 'This pipeline defines no on_execution_* hook.'],
    [['on_execution_complete'], 'This pipeline defines no on_execution_failed hook.'],
  ] as const) {
    test(`names no hook that the pipeline has not: ${hooks.join() || 'none'}`, async ({ page, api, server }) => {
      // The manager marks every ended run's hooks as fired.
      const e = run(api, { hooks_fired_at: ago(19), hooks_finished_at: ago(18) }, {}, 1)
      api.db.pipelines[0].end_hooks = [...hooks]
      await open(page, `/executions?run=${e.execution_id}&view=hooks`, server)
      await expect(hook(page)).toContainText(text)
      await expect(shown(page)).not.toContainText(/fired|Hook finished/)
    })
  }

  test('believes the row of a pipeline that is not registered any more', async ({ page, api, server }) => {
    const e = run(api, { hooks_fired_at: ago(19), hooks_finished_at: ago(18) }, {}, 1)
    api.db.pipelines = []
    await open(page, `/executions?run=${e.execution_id}&view=hooks`, server)
    await expect(events(page).last()).toContainText('Hook finished')
    await expect(hook(page)).toContainText('Returned normally')
  })
})
