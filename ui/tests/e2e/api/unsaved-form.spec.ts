// A form that holds something typed asks before the way to another page takes it along.
import type { Page } from '@playwright/test'
import { ago, archivedRow, execution } from '../../fake/api'
import { expect, open, openFolders, pick, test, titled, toast } from '../fixtures'

const form = (page: Page, pipeline = 'orders_sync') => page.getByRole('dialog', { name: `Run ${pipeline}` })
const limit = (page: Page) => form(page).locator('#p-limit')
const ask = (page: Page) => page.getByRole('dialog', { name: 'Discard what you typed?' })
const keep = (page: Page) => ask(page).getByRole('button', { name: 'Keep editing' }).click()
const discard = (page: Page) => ask(page).getByRole('button', { name: 'Discard' }).click()

async function search(page: Page, text: string) {
  await page.keyboard.press('Control+k')
  const box = page.getByPlaceholder('Pipeline, execution ID or page')
  await box.fill(text)
  await page.keyboard.press('Enter')
  // Opened again while it still closes, it is under a panel that came meanwhile.
  await expect(box).toHaveCount(0)
}

/** Types a limit, and sees the form ask on Close: Playwright's next step can come before the page has drawn this one. */
async function typeLimit(page: Page) {
  await limit(page).fill('7')
  await form(page).getByRole('button', { name: 'Close', exact: true }).click()
  await keep(page)
  await expect(ask(page)).toBeHidden()
  await expect(limit(page)).toHaveValue('7')
}

/** The pipelines, then the form: there is a page to go back to. */
async function openForm(page: Page) {
  await page.getByRole('link', { name: 'Pipelines' }).first().click()
  await openFolders(page)
  await page.getByRole('link', { name: 'Run orders_sync' }).click()
  await expect(limit(page)).toBeVisible()
}

/** Fills in what is required and presses Start. */
async function start(page: Page) {
  await pick(page, form(page).locator('#p-region'), 'eu')
  for (const name of ['Next: when and how', 'Next: check and start', 'Start orders_sync']) await form(page).getByRole('button', { name }).click()
}

test('search asks first, and goes there once the reader discards', async ({ page, server }) => {
  await open(page, '/settings', server)
  await openForm(page)
  await typeLimit(page)
  await search(page, 'Errors')
  await expect(ask(page).getByRole('button', { name: 'Keep editing' })).toBeVisible()
  await expect(page).toHaveURL(/#\/pipelines\/orders_sync\/run$/)
  await page.keyboard.press('Escape')
  await expect(ask(page)).toBeHidden()
  await expect(limit(page)).toHaveValue('7')

  await search(page, 'Errors')
  await discard(page)
  await titled(page, 'Errors')
  await expect(ask(page)).toBeHidden()
})

test('the browser’s Back and Forward ask first, and the address stays the form’s', async ({ page, server }) => {
  await open(page, '/settings', server)
  await openForm(page)
  await search(page, 'DLQ')
  await titled(page, 'DLQ')
  await page.goBack()
  await typeLimit(page)

  await page.goForward()
  await keep(page)
  await expect(page).toHaveURL(/#\/pipelines\/orders_sync\/run$/)
  await page.goBack()
  await keep(page)
  await expect(page).toHaveURL(/#\/pipelines\/orders_sync\/run$/)
  await expect(limit(page)).toHaveValue('7')
  await page.goBack()
  await discard(page)
  await titled(page, 'Pipelines')
  await expect(form(page)).toBeHidden()
  // The way forward is still there, to an empty form that asks nothing.
  await page.goForward()
  await expect(limit(page)).toHaveValue('100')
  await page.goForward()
  await titled(page, 'DLQ')
})

test('a link in a message asks first', async ({ page, server }) => {
  await open(page, '/pipelines/orders_sync/run', server)
  await start(page)
  // Started: nothing is left to lose.
  await expect(form(page)).toBeHidden()
  await expect(ask(page)).toBeHidden()
  await openFolders(page)
  await page.getByRole('link', { name: 'Run orders_sync' }).click()
  await typeLimit(page)
  await toast(page).getByRole('link', { name: 'Open the run' }).click()
  await discard(page)
  await expect(page).toHaveURL(/#\/executions\?run=/)
})

// The demo answers at once: before the page has drawn that the form is being sent.
for (const [answers, behind] of [['later', 'the API'], ['at once', 'the demo']] as const)
  test(`a run that was queued leaves nothing to ask about, when ${behind} answers ${answers}`, async ({ page, api, server }) => {
    const [pipeline, choice, choose] = behind === 'the API' ? ['orders_sync', '#p-region', 'eu'] : ['catalog_snapshot', '#p-market', 'fr']
    if (behind === 'the demo') api.fail('GET', /^\/config$/, 404)
    await open(page, `/pipelines/${pipeline}/run`, server)
    await pick(page, form(page, pipeline).locator(choice), choose)
    for (const name of ['Next: when and how', 'Later', 'Next: check and start', 'Queue run']) await form(page, pipeline).getByRole('button', { name }).click()
    await expect(toast(page)).toContainText('queued in the DLQ')
    await expect(form(page, pipeline)).toBeHidden()
    await expect(ask(page)).toBeHidden()
    await expect(page).toHaveURL(/#\/pipelines$/)
    await toast(page).getByRole('link', { name: 'Open DLQ' }).click()
    await titled(page, 'DLQ')
  })

test('a form over a run is asked about when that run is left, not one that stays under it', async ({ page, api, server }) => {
  const done = { state: 'completed', created_at: ago(20), completed_at: ago(10) } as const
  api.db.executions = [execution({ execution_id: 'aaaa1111-run', ...done }), execution({ execution_id: 'bbbb2222-run', ...done })]
  api.db.archive = [archivedRow()]
  await open(page, '/dlq?tab=archive', server)
  await page.getByRole('button', { name: 'Queue again…' }).click()
  await page.getByLabel(/^Reason/).fill('later')
  await search(page, 'aaaa1111')
  await page.getByRole('button', { name: 'Run again' }).click()
  await expect(ask(page)).toBeHidden()
  await typeLimit(page)

  await search(page, 'bbbb2222')
  await keep(page)
  await expect(page).toHaveURL(/run=aaaa1111-run/)
  await expect(limit(page)).toHaveValue('7')
  await search(page, 'bbbb2222')
  await discard(page)
  await expect(page).toHaveURL(/run=bbbb2222-run/)
  // The one left is of the queue's form.
  await expect(page.locator('#p-limit')).toHaveCount(1)
  // The run is over the queue's form, which is still there.
  await page.goBack()
  await page.goBack()
  await expect(page).toHaveURL(/#\/dlq\?tab=archive$/)
  await expect(ask(page)).toBeHidden()
  await expect(page.getByLabel(/^Reason/)).toHaveValue('later')
})

test('the question is over a run that was opened over the form', async ({ page, api, server }) => {
  api.db.executions = [execution({ execution_id: 'aaaa1111-run', state: 'completed', created_at: ago(20), completed_at: ago(10) })]
  api.db.archive = [archivedRow()]
  await open(page, '/dlq?tab=archive', server)
  await page.getByRole('button', { name: 'Queue again…' }).click()
  await page.getByLabel(/^Reason/).fill('later')
  await search(page, 'aaaa1111')
  const run = page.getByRole('dialog', { name: 'orders_sync' })
  await expect(run).toBeVisible()

  await search(page, 'Errors')
  await keep(page)
  await expect(ask(page)).toBeHidden()
  await expect(run).toBeVisible()
  await search(page, 'Errors')
  // It is drawn before it has the focus; until then Escape is the run's.
  await expect(ask(page).getByRole('button', { name: 'Keep editing' })).toBeFocused()
  // Escape answers the question only.
  await page.keyboard.press('Escape')
  await expect(ask(page)).toBeHidden()
  await expect(run).toBeVisible()
  await run.getByRole('button', { name: 'Close', exact: true }).click()
  await expect(page.getByLabel(/^Reason/)).toHaveValue('later')

  await search(page, 'Errors')
  await discard(page)
  await titled(page, 'Errors')
})

test('reloading the page asks only for a form that holds something', async ({ page, server }) => {
  const asked: string[] = []
  page.on('dialog', (d) => {
    asked.push(d.type())
    void d.accept()
  })
  await open(page, '/settings', server)
  await openForm(page)
  await limit(page).focus()
  await page.reload()
  await expect(limit(page)).toHaveValue('100')
  expect(asked).toEqual([])
  await typeLimit(page)
  await page.reload()
  await expect(limit(page)).toHaveValue('100')
  expect(asked).toEqual(['beforeunload'])
})

test('a query written in Archaeologist counts as typed', async ({ page, api, server }) => {
  api.db.searchable = [{ name: 'orders_archive', url: 'http://es:9200', index: 'orders-*' }]
  await open(page, '/pipelines/enrich_users/run', server)
  const archaeologist = page.getByRole('dialog', { name: 'Archaeologist' })
  await page.getByRole('button', { name: 'Open Archaeologist' }).click()
  await archaeologist.getByLabel('ID field').fill('order_id')
  // Its own panel closes at once: the form under it keeps what is written there.
  await page.keyboard.press('Escape')
  await expect(archaeologist).toBeHidden()
  await page.keyboard.press('Escape')
  await keep(page)
  await page.getByRole('button', { name: 'Open Archaeologist' }).click()
  await expect(archaeologist.getByLabel('ID field')).toHaveValue('order_id')
  await archaeologist.getByLabel('ID field').fill('')
  await page.keyboard.press('Escape')
  await expect(archaeologist).toBeHidden()
  await page.keyboard.press('Escape')
  await expect(form(page, 'enrich_users')).toBeHidden()
})

test.describe('an API with a token', () => {
  test.use({ token: 'secret' })

  test('Back to the page the reader signed in on asks first', async ({ page, server }) => {
    await open(page, '/pipelines', server)
    await page.getByRole('textbox', { name: 'API token' }).fill('secret')
    await page.keyboard.press('Enter')
    await openFolders(page)
    await page.getByRole('link', { name: 'Run orders_sync' }).click()
    await typeLimit(page)
    await page.goBack()
    await keep(page)
    await expect(page).toHaveURL(/#\/pipelines\/orders_sync\/run$/)
    await expect(limit(page)).toHaveValue('7')
  })

  test('being signed out is not held up by a form', async ({ page, api, server }) => {
    await page.clock.install()
    await open(page, '/pipelines/orders_sync/run', server)
    await page.getByRole('textbox', { name: 'API token' }).fill('secret')
    await page.keyboard.press('Enter')
    await typeLimit(page)
    // Revoked: the next read says so.
    api.fail('GET', /./, 401)
    await page.clock.runFor(20_000)
    await expect(page.getByRole('heading', { name: 'Sign in' })).toBeVisible()
    await expect(ask(page)).toBeHidden()
  })
})
