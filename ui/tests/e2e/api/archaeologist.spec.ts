import type { Page } from '@playwright/test'
import type { FoundRecords } from '../../../src/api/schema'
import type { FakeApi } from '../../fake/api'
import type { Served } from '../server'
import { expect, open, pick, test, toast } from '../fixtures'

const SOURCES = [
  { name: 'orders_archive', url: 'http://es:9200', index: 'orders-*' },
  { name: 'crm_orders', url: 'http://crm:9200', index: 'sync-{{ day }}' },
  { name: 'customers', url: 'http://es:9200', index: '' },
]
const QUERY = '{"term": {"status": "failed"}}'

const box = (page: Page) => page.getByRole('group', { name: 'Records from Elasticsearch' })
const panel = (page: Page) => page.getByRole('dialog', { name: 'Archaeologist' })
/** The step of the panel that is open. */
const step = (page: Page) => panel(page).locator('[aria-current="step"]')
const query = (page: Page) => panel(page).getByLabel(/^Query/)
const press = (page: Page, name: string | RegExp) => panel(page).getByRole('button', { name }).click()
const inForm = (page: Page, name: string | RegExp) => page.getByRole('button', { name }).click()
const searches = (api: FakeApi) => api.sent('POST', /^\/archaeologist\/search$/)
const started = (api: FakeApi) => api.sent('POST', /^\/archaeologist\/run$/)

async function opened(page: Page, api: FakeApi, server: Served) {
  api.db.searchable = SOURCES
  await open(page, '/pipelines/enrich_users/run', server)
  await box(page).getByRole('button', { name: 'Open Archaeologist' }).click()
}

/** To the second step, looking in orders_archive for order_id. */
async function placed(page: Page, api: FakeApi, server: Served) {
  await opened(page, api, server)
  await pick(page, panel(page).getByLabel('Elasticsearch source'), 'orders_archive')
  await panel(page).getByLabel('ID field').fill('order_id')
  await press(page, 'Next: write the query')
}

async function searched(page: Page, api: FakeApi, server: Served) {
  await placed(page, api, server)
  await query(page).fill(QUERY)
  await press(page, 'Find records')
  await expect(step(page)).toContainText('Check and load')
}

async function approved(page: Page, api: FakeApi, server: Served) {
  await searched(page, api, server)
  await press(page, 'Approve and load 2 records')
  await expect(panel(page)).toBeHidden()
}

/** From the records to the last step, and starts the run. */
async function startRun(page: Page) {
  await inForm(page, 'Next: when and how')
  await inForm(page, 'Next: check and start')
  await inForm(page, 'Start enrich_users')
}

/** What a search answers, as the manager does. */
const answers = (over: Partial<FoundRecords>): FoundRecords => ({
  source: 'orders_archive', index: 'orders-*', id_field: 'order_id', query: JSON.parse(QUERY) as Record<string, unknown>, pit_id: 'pit-x', records: 2, digest: 'd', documents: 2, repeated: 0, without_id: 0, samples: ['A-1', 'A-2'], minutes: 30, ...over,
})

test('finds the records in three steps, and the run starts with the search, not with the records', async ({ page, api, server }) => {
  await opened(page, api, server)
  await expect(panel(page)).toContainText('Find records in Elasticsearch for enrich_users')
  await expect(step(page)).toContainText('Where to look')
  await expect(step(page)).toContainText('The Elasticsearch sources in your sources/ folder.')
  const next = panel(page).getByRole('button', { name: 'Next: write the query' })
  await expect(next).toBeDisabled()
  await pick(page, panel(page).getByLabel('Elasticsearch source'), 'orders_archive')
  await expect(step(page)).toContainText('http://es:9200')
  await expect(panel(page).getByLabel('Index')).toHaveValue('orders-*')
  await expect(next).toBeDisabled()
  await panel(page).getByLabel('ID field').fill(' order_id ')
  await panel(page).getByLabel('ID field').press('Enter')

  await expect(step(page)).toContainText('Which documents')
  await expect(query(page)).toBeFocused()
  await expect(query(page)).toHaveAccessibleDescription('Searching only reads.')
  await expect(panel(page).getByRole('button', { name: 'Find records' })).toBeDisabled()
  await query(page).fill(QUERY)
  await press(page, 'Find records')

  await expect(step(page)).toContainText('2 records to load')
  await expect(step(page)).toContainText('4 documents match. 1 repeated ID is loaded once. 1 has no order_id and is left out.')
  await expect(panel(page).getByRole('list', { name: 'order_id values' }).getByRole('listitem')).toHaveText(['A-1', 'A-2'])
  const approve = panel(page).getByRole('button', { name: 'Approve and load 2 records' })
  await expect(approve).toBeFocused()
  expect(searches(api)[0].body).toEqual({ source: 'orders_archive', index: 'orders-*', id_field: 'order_id', query: { term: { status: 'failed' } }, replaces: null })
  await approve.press('Enter')

  // Loading starts nothing.
  await expect(panel(page)).toBeHidden()
  await expect(box(page)).toContainText('2 records loaded from Elasticsearch')
  await expect(box(page)).toContainText('order_id of orders_archive, orders-*. Start the run within 30 minutes.')
  await expect(page.getByLabel(/^records/)).toHaveCount(0)
  expect(started(api)).toHaveLength(0)

  await inForm(page, 'Next: when and how')
  // The search is kept for half an hour, so the run cannot wait.
  await expect(page.getByRole('button', { name: 'Later' })).toHaveCount(0)
  await expect(page.getByText(/^Now\. Records from Archaeologist are kept for 30 minutes/)).toBeVisible()
  await inForm(page, 'Local')
  await inForm(page, 'Next: check and start')
  await expect(page.getByText(/2 records in 1 job\./)).toBeVisible()
  await inForm(page, 'Show request')
  await expect(page.getByLabel('The same request with curl')).toContainText('/archaeologist/run')
  await page.getByLabel(/^Reason/).fill('INC-1')
  await inForm(page, 'Start enrich_users')
  await expect(toast(page)).toContainText('enrich_users started.')
  expect(started(api).map((c) => c.body)).toEqual([
    {
      pipeline_name: 'enrich_users',
      found: { source: 'orders_archive', index: 'orders-*', id_field: 'order_id', query: { term: { status: 'failed' } }, pit_id: 'pit-1', records: 2, digest: 'two' },
      runtime_params: { ratio: 0.5 },
      mode: 'local',
      rate_limit: null,
      record_rate_limit: null,
      reason: 'INC-1',
    },
  ])
  expect(api.sent('POST', /^\/pipelines\//)).toHaveLength(0)
})

test('one record, and more than are shown, read as such', async ({ page, api, server }) => {
  const one = api.fail('POST', /search$/, 200, answers({ records: 1, documents: 1, samples: ['A-1'] }))
  await searched(page, api, server)
  await expect(step(page)).toContainText('1 record to load1 document matches.')
  await expect(step(page)).not.toContainText('repeated')
  await expect(step(page)).not.toContainText('left out')
  one()
  api.fail('POST', /search$/, 200, answers({ records: 1200, documents: 1210, repeated: 7, without_id: 3 }))
  await press(page, 'Change: Which documents')
  await press(page, 'Find records')
  await expect(step(page)).toContainText('1,200 records to load1,210 documents match. 7 repeated IDs are loaded once. 3 have no order_id and are left out.')
  await expect(panel(page).getByRole('list', { name: 'First 2 order_id values' })).toBeVisible()
  await press(page, 'Approve and load 1,200 records')
  await expect(box(page)).toContainText('1,200 records loaded from Elasticsearch')
  await box(page).getByRole('button', { name: 'Remove' }).click()
  await expect(page.getByLabel(/^records/)).toBeVisible()
})

test('one record is loaded as one', async ({ page, api, server }) => {
  api.fail('POST', /search$/, 200, answers({ records: 1, documents: 1, samples: ['A-1'] }))
  await searched(page, api, server)
  await press(page, 'Approve and load 1 record')
  await expect(box(page)).toContainText('1 record loaded from Elasticsearch')
})

test('nothing found has nothing to load, only the way back to the query', async ({ page, api, server }) => {
  api.fail('POST', /search$/, 200, answers({ records: 0, documents: 0, samples: [] }))
  await searched(page, api, server)
  await expect(step(page)).toContainText('No records found0 documents match.')
  await expect(panel(page).getByRole('button', { name: /^Approve/ })).toHaveCount(0)
  await expect(panel(page).getByRole('button', { name: 'Change: Which documents' })).toBeFocused()
  // So Enter goes back to the query.
  await page.keyboard.press('Enter')
  await expect(query(page)).toBeFocused()
  await expect(query(page)).toHaveValue(QUERY)
})

test('an index that was typed is kept when the source changes', async ({ page, api, server }) => {
  await opened(page, api, server)
  const source = panel(page).getByLabel('Elasticsearch source')
  const index = panel(page).getByLabel('Index')
  await pick(page, source, 'orders_archive')
  await expect(index).toHaveValue('orders-*')
  // An index with a template in it is no start, and one source names none.
  await pick(page, source, 'crm_orders')
  await expect(index).toHaveValue('')
  await pick(page, source, 'customers')
  await expect(index).toHaveValue('')
  await index.fill('mine')
  await pick(page, source, 'orders_archive')
  await expect(index).toHaveValue('mine')
})

test('refuses a query that is not one before it asks', async ({ page, api, server }) => {
  await placed(page, api, server)
  const wrong: [string, RegExp][] = [
    ['{nope', /^Not valid JSON: /],
    ['[1]', /^The query must be a JSON object, e\.g\. /],
    ['null', /^The query must be a JSON object, e\.g\. /],
    ['7', /^The query must be a JSON object, e\.g\. /],
    ['{"term": {"id": 4611686018427387905}}', /^A number here is too long for a browser, which would round it\. Put it in quotes/],
  ]
  for (const [typed, why] of wrong) {
    await query(page).fill(typed)
    await press(page, 'Find records')
    await expect(panel(page).getByRole('alert')).toHaveText(why)
    await expect(query(page)).toHaveAttribute('aria-invalid', 'true')
  }
  // Typing takes the reproach away.
  await query(page).fill('{"term": {"id": "4611686018427387905"}}')
  await expect(panel(page).getByRole('alert')).toHaveCount(0)
  expect(searches(api)).toHaveLength(0)
  await press(page, 'Find records')
  await expect(step(page)).toContainText('2 records to load')
})

for (const [status, body, says] of [
  [422, { detail: 'Elasticsearch refused the search: unknown query [trem]' }, 'Elasticsearch refused the search: unknown query [trem] (422)'],
  [503, { detail: 'Elasticsearch did not answer (ConnectionTimeout)' }, 'Elasticsearch did not answer (ConnectionTimeout) (503)'],
] as const)
  test(`says why a search failed (${status}), and forgets it once it looks elsewhere`, async ({ page, api, server }) => {
    const again = api.fail('POST', /search$/, status, body)
    await placed(page, api, server)
    await query(page).fill(QUERY)
    await press(page, 'Find records')
    await expect(panel(page).getByRole('alert')).toHaveText(says)
    await expect(query(page)).toBeFocused()
    await press(page, 'Change: Where to look')
    await expect(panel(page).getByLabel('Elasticsearch source')).toBeFocused()
    await panel(page).getByLabel('Index').fill('orders-2026')
    await press(page, 'Next: write the query')
    await expect(panel(page).getByRole('alert')).toHaveCount(0)
    again()
    await press(page, 'Find records')
    await expect(step(page)).toContainText('2 records to load')
    expect(searches(api)[1].body).toMatchObject({ index: 'orders-2026', replaces: null })
  })

test('a search that got no answer did nothing, and says no more than that', async ({ page, api, server }) => {
  await placed(page, api, server)
  await query(page).fill(QUERY)
  await server.down()
  await press(page, 'Find records')
  await expect(panel(page).getByRole('alert')).toHaveText('The API did not answer.')
})

test('while it searches, the query and the steps stay as they are', async ({ page, api, server }) => {
  await placed(page, api, server)
  await query(page).fill(QUERY)
  const answer = server.hold('POST', /search$/)
  await press(page, 'Find records')
  await expect(panel(page).getByRole('button', { name: 'Searching…' })).toBeDisabled()
  await expect(query(page)).toHaveAttribute('readonly')
  await expect(panel(page).getByRole('button', { name: 'Change: Where to look' })).toBeDisabled()
  answer()
  await expect(step(page)).toContainText('2 records to load')
})

test('a new search closes the one it replaces, but not the one that is loaded', async ({ page, api, server }) => {
  await searched(page, api, server)
  const again = async () => {
    await press(page, 'Change: Which documents')
    await press(page, 'Find records')
    await expect(step(page)).toContainText('2 records to load')
  }
  await press(page, 'Change: Where to look')
  await pick(page, panel(page).getByLabel('Elasticsearch source'), 'crm_orders')
  await panel(page).getByLabel('Index').fill('crm')
  await press(page, 'Next: write the query')
  await press(page, 'Find records')
  await expect(step(page)).toContainText('2 records to load')
  await press(page, 'Approve and load 2 records')
  await box(page).getByRole('button', { name: 'Change' }).click()
  // It is as it was left.
  await expect(step(page)).toContainText('2 records to load')
  await expect(panel(page)).toContainText('crm_orders · crm · order_id')
  await again()
  await again()
  expect(searches(api).map((c) => (c.body as { replaces: unknown }).replaces)).toEqual([null, { source: 'orders_archive', pit_id: 'pit-1' }, null, { source: 'crm_orders', pit_id: 'pit-3' }])
  // Closed without approving, the ones loaded before stay.
  await panel(page).getByRole('button', { name: 'Close' }).click()
  await startRun(page)
  await expect(toast(page)).toContainText('enrich_users started.')
  expect(started(api)[0].body).toMatchObject({ found: { pit_id: 'pit-2' } })
})

test('loaded records can be taken out, and the run is then the pasted ones', async ({ page, api, server }) => {
  await approved(page, api, server)
  await box(page).getByRole('button', { name: 'Remove' }).click()
  await page.getByLabel(/^records/).fill('["a"]')
  await inForm(page, 'Next: when and how')
  await inForm(page, 'Later')
  await inForm(page, 'Change: Records and parameters')
  // Not offered for a run that waits: the search would be gone.
  await expect(page.getByLabel(/^records/)).toHaveValue('["a"]')
  await expect(box(page)).toHaveCount(0)
  await inForm(page, 'Next: when and how')
  await inForm(page, 'Now')
  await inForm(page, 'Next: check and start')
  await inForm(page, 'Start enrich_users')
  await expect(toast(page)).toContainText('enrich_users started.')
  expect(started(api)).toHaveLength(0)
  expect(api.sent('POST', /^\/pipelines\/enrich_users\/run$/)[0].body).toEqual({ records: ['a'] })
})

test('a search that is gone when the run starts is asked again with the same query', async ({ page, api, server }) => {
  await approved(page, api, server)
  const refuses = api.fail('POST', /^\/archaeologist\/run$/, 409, { detail: 'The search is older than 30 minutes. Find the records again.' })
  await startRun(page)
  await expect(page.getByRole('alert')).toHaveText('The search is older than 30 minutes. Find the records again. (409)')
  await inForm(page, 'Change: Records and parameters')
  await expect(box(page)).toContainText('This search is gone: find the records again.')
  await box(page).getByRole('button', { name: 'Change' }).click()
  await expect(step(page)).toContainText('Which documents')
  await expect(query(page)).toHaveValue(QUERY)
  await press(page, 'Find records')
  await press(page, 'Approve and load 2 records')
  await expect(box(page)).toContainText('Start the run within 30 minutes.')
  refuses()
  await startRun(page)
  await expect(toast(page)).toContainText('enrich_users started.')
  const sent = started(api).map((c) => c.body as { found: { pit_id: string } })
  expect(sent.map((b) => b.found.pit_id)).toEqual(['pit-1', 'pit-2'])
  // There is nothing left of the first search to close.
  expect(searches(api)[1].body).toMatchObject({ replaces: null })
})

test('a run refused for something else keeps the search', async ({ page, api, server }) => {
  await approved(page, api, server)
  api.fail('POST', /^\/archaeologist\/run$/, 422, { detail: 'ratio: must be under 1' })
  await startRun(page)
  await expect(page.getByRole('alert')).toHaveText('ratio: must be under 1 (422)')
  await inForm(page, 'Change: Records and parameters')
  await expect(box(page)).toContainText('Start the run within 30 minutes.')
})

test('a project without a source to search says how to add one', async ({ page, api, server }) => {
  api.db.searchable = []
  await open(page, '/pipelines/enrich_users/run', server)
  await box(page).getByRole('button', { name: 'Open Archaeologist' }).click()
  await expect(panel(page)).toContainText('No Elasticsearch source to search. Add a function to sources/ that returns an elastic_source(…), is annotated -> BaseSource and needs no arguments.')
  await expect(panel(page).getByRole('button', { name: 'Next: write the query' })).toHaveCount(0)
})

test('is not offered by a manager from before it, nor where it is turned off', async ({ page, api, server }) => {
  await open(page, '/pipelines/enrich_users/run', server)
  await expect.poll(() => api.sent('GET', /^\/archaeologist\/sources$/).length).toBeGreaterThan(0)
  await expect(page.getByLabel(/^records/)).toBeVisible()
  await expect(box(page)).toHaveCount(0)

  api.db.searchable = SOURCES
  api.fail('GET', /^\/archaeologist\/sources$/, 200, { enabled: false, sources: [] })
  const asked = page.waitForResponse(/archaeologist\/sources/)
  await page.reload()
  await (await asked).finished()
  await expect(page.getByLabel(/^records/)).toBeVisible()
  await expect(box(page)).toHaveCount(0)
})

test('is not asked for a pipeline that pulls its records', async ({ page, api, server }) => {
  api.db.searchable = SOURCES
  await open(page, '/pipelines/orders_sync/run', server)
  await expect(page.getByLabel(/^region/)).toBeVisible()
  await expect(box(page)).toHaveCount(0)
  expect(api.sent('GET', /^\/archaeologist\/sources$/)).toHaveLength(0)
})

test('says that the sources could not be read, and reads them again', async ({ page, api, server }) => {
  api.db.searchable = SOURCES
  const back = api.fail('GET', /^\/archaeologist\/sources$/, 502, { error: 'The manager is unavailable' })
  await open(page, '/pipelines/enrich_users/run', server)
  await expect(box(page)).toContainText('The sources to search could not be read. The manager is unavailable (502)')
  back()
  const answer = server.hold('GET', /^\/archaeologist\/sources$/)
  await box(page).getByRole('button', { name: 'Try again' }).click()
  await expect(box(page).getByRole('button', { name: 'Reading…' })).toBeVisible()
  answer()
  await expect(box(page).getByRole('button', { name: 'Open Archaeologist' })).toBeFocused()
})

test('an index that was typed first stays when the source is chosen', async ({ page, api, server }) => {
  await opened(page, api, server)
  await panel(page).getByLabel('Index').fill('orders-2026')
  await pick(page, panel(page).getByLabel('Elasticsearch source'), 'orders_archive')
  await expect(panel(page).getByLabel('Index')).toHaveValue('orders-2026')
})
