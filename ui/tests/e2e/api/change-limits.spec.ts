import type { Page } from '@playwright/test'
import type { execution, FakeApi } from '../../fake/api'
import { expect, open, test, toast } from '../fixtures'

const RUN = 'e-run-0001'
const ROUTE = /\/rate-limit$/

const panel = (page: Page) => page.getByRole('dialog', { name: 'orders_sync', exact: true })
const opener = (page: Page) => panel(page).getByRole('button', { name: 'Change limits' })
const form = (page: Page) => page.getByRole('dialog', { name: 'Change this run’s rate limits' })
const jobs = (page: Page) => form(page).getByLabel('Job rate limit')
const records = (page: Page) => form(page).getByLabel('Record rate limit')
const change = (page: Page) => form(page).getByRole('button', { name: 'Change', exact: true })
const bodies = (api: FakeApi) => api.sent('PATCH', ROUTE).map((c) => c.body)

function run(api: FakeApi, over: Partial<ReturnType<typeof execution>>) {
  const e = api.db.executions.find((x) => x.execution_id === RUN)!
  Object.assign(e, over)
  api.db.stats.delete(RUN)
}

test('changes one limit of a running run, sending only that one', async ({ page, api, server }) => {
  run(api, { rate_limit: 600, record_rate_limit: 6000 })
  await open(page, `/executions?run=${RUN}`, server)
  await expect(panel(page)).toContainText('600 jobs / min · 6,000 records / min')
  await opener(page).click()
  await expect(jobs(page)).toHaveValue('600')
  await expect(records(page)).toHaveValue('6000')
  await expect(change(page)).toBeDisabled()
  await jobs(page).fill('120')
  await change(page).click()
  await expect(toast(page)).toContainText('Job rate limit: 120 jobs / min. It holds within about a second.')
  await expect(form(page)).toBeHidden()
  await expect(panel(page)).toContainText('120 jobs / min · 6,000 records / min')
  expect(bodies(api)).toEqual([{ rate_limit: 120 }])
})

test('an emptied limit is lifted, and a paused run says when it holds', async ({ page, api, server }) => {
  run(api, { state: 'paused', rate_limit: 600, record_rate_limit: 6000 })
  await open(page, `/executions?run=${RUN}&view=params`, server)
  await opener(page).click()
  await jobs(page).fill('')
  await records(page).fill('0')
  await change(page).click()
  await expect(toast(page)).toContainText('Job rate limit: None. Record rate limit: None. Nothing new is sent until the run is resumed.')
  expect(bodies(api)).toEqual([{ rate_limit: 0, record_rate_limit: 0 }])
})

test('says what is wrong with a limit, and sends nothing', async ({ page, api, server }) => {
  await open(page, `/executions?run=${RUN}`, server)
  await opener(page).click()
  await jobs(page).fill('fast')
  await records(page).fill('-1')
  await change(page).click()
  await expect(form(page)).toContainText('Enter a number of jobs per minute')
  await expect(form(page)).toContainText('Enter a number of records per minute')
  expect(bodies(api)).toEqual([])
  await form(page).getByRole('button', { name: 'Cancel' }).click()
  await expect(form(page)).toBeHidden()
  // Opened again, it starts from the run's own limits.
  await opener(page).click()
  await expect(jobs(page)).toHaveValue('')
  await expect(form(page)).not.toContainText('Enter a number')
})

test('a refused change says why and keeps what was typed', async ({ page, api, server }) => {
  api.fail('PATCH', ROUTE, 409, { detail: `Execution '${RUN}' is already finished` })
  await open(page, `/executions?run=${RUN}`, server)
  await opener(page).click()
  await jobs(page).fill('60')
  await change(page).click()
  await expect(toast(page)).toContainText('is already finished (409)')
  await expect(jobs(page)).toHaveValue('60')
  await expect(change(page)).toBeEnabled()
})

test('warns that an API destination may not keep to a record limit', async ({ page, api, server }) => {
  api.db.pipelines.find((p) => p.name === 'orders_sync')!.destination = { type: 'ApiDestination' }
  await open(page, `/executions?run=${RUN}`, server)
  await opener(page).click()
  await jobs(page).fill('60')
  await expect(form(page)).not.toContainText('cannot keep to a record limit')
  await records(page).fill('500')
  await expect(form(page)).toContainText('cannot keep to a record limit')
})

test('while its jobs are planned, a run may still get its pipeline’s limits', async ({ page, api, server }) => {
  run(api, { plan_complete: false })
  await open(page, `/executions?run=${RUN}`, server)
  await expect(panel(page)).toContainText('None so far')
})

test('a run that is over, or has not started, offers no change', async ({ page, api, server }) => {
  run(api, { state: 'pending' })
  await open(page, `/executions?run=${RUN}`, server)
  await expect(panel(page).getByRole('button', { name: 'Pause' })).toBeVisible()
  await expect(opener(page)).toBeHidden()
  await open(page, '/executions?run=e-old-0003&view=params', server)
  await expect(page.getByText('Plan and limits')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Change limits' })).toBeHidden()
})
